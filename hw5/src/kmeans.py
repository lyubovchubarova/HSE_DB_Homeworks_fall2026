from dataclasses import dataclass
import time

import numpy as np


@dataclass
class KMeansResult:
    centers: np.ndarray
    history: list
    wcss: float
    n_iter: int
    stop_reason: str


def assign(x, centers):
    x = np.asarray(x, dtype=np.float64)
    distances = ((x * x).sum(axis=1)[:, None]
                 + (centers * centers).sum(axis=1)[None, :] - 2 * x @ centers.T)
    np.maximum(distances, 0., out=distances)
    labels = distances.argmin(axis=1)
    return labels, distances[np.arange(len(x)), labels]


def aggregate(x, centers):
    x = np.asarray(x, dtype=np.float64)
    labels, distances = assign(x, centers)
    k = len(centers)
    count = np.bincount(labels, minlength=k)
    sums = np.zeros_like(centers, dtype=np.float64)
    for j in range(k):
        sums[j] = x[labels == j].sum(axis=0)
    wcss = np.bincount(labels, weights=distances, minlength=k)
    return count, sums, wcss


def update_centers(count, sums, previous):
    new = previous.copy()
    used = count > 0
    new[used] = sums[used] / count[used, None]
    return new


def validate(x):
    x = np.asarray(x, dtype=np.float64)
    if x.ndim != 2 or not len(x) or not x.shape[1] or not np.isfinite(x).all():
        raise ValueError("Нужна непустая матрица без NaN и Inf")
    return x


def check_wcss(current, previous):
    if current > previous + 1e-8 + abs(previous) * 1e-10:
        raise RuntimeError("WCSS вырос")


def local_fit(x, k, seed=42, init="k-means++", max_iter=100, tol=1e-4,
              initial_centers=None):
    x = validate(x)
    if not 1 <= k <= len(x) or max_iter < 1 or tol < 0:
        raise ValueError("Неверные параметры K-Means")
    rng = np.random.default_rng(seed)
    if initial_centers is not None:
        centers = validate(initial_centers).copy()
        if centers.shape != (k, x.shape[1]):
            raise ValueError("Неверная форма центров")
    elif init == "random":
        centers = x[rng.choice(len(x), k, replace=False)].copy()
    elif init == "k-means++":
        selected = [int(rng.integers(len(x)))]
        while len(selected) < k:
            _, distances = assign(x, x[selected])
            if distances.sum() > 0:
                selected.append(int(rng.choice(len(x), p=distances / distances.sum())))
            else:
                selected.append(next(i for i in range(len(x)) if i not in selected))
        centers = x[selected].copy()
    else:
        raise ValueError("Неизвестная инициализация")
    history, previous = [], float("inf")
    started = time.perf_counter()
    reason = "max_iter"
    for iteration in range(1, max_iter + 1):
        count, sums, cluster_wcss = aggregate(x, centers)
        wcss = float(cluster_wcss.sum())
        check_wcss(wcss, previous)
        new = update_centers(count, sums, centers)
        shift = float(np.linalg.norm(new - centers, axis=1).max())
        history.append(dict(iteration=iteration, WCSS=wcss, center_shift=shift,
                            elapsed_seconds=time.perf_counter() - started,
                            count=int(count.sum()), phase="assignment"))
        centers, previous = new, wcss
        if shift <= tol:
            reason = "tol"
            break
    _, distances = assign(x, centers)
    wcss = float(distances.sum())
    check_wcss(wcss, previous)
    history.append(dict(iteration=iteration + 1, WCSS=wcss, center_shift=0.,
                        elapsed_seconds=time.perf_counter() - started,
                        count=len(x), phase="final_evaluation"))
    return KMeansResult(centers, history, wcss, iteration, reason)


def add_states(a, b):
    return a[0] + b[0], a[1] + b[1], a[2] + b[2]


def score(points_rdd, centers):
    broadcast = points_rdd.context.broadcast(np.asarray(centers, dtype=np.float64))

    def partition(rows):
        c = broadcast.value
        state = (np.zeros(len(c), dtype=np.int64), np.zeros_like(c), np.zeros(len(c)))
        for _, x in rows:
            state = add_states(state, aggregate(x, c))
        yield state

    try:
        count, sums, wcss = points_rdd.mapPartitions(partition).treeReduce(add_states)
        return count, sums, float(wcss.sum())
    finally:
        broadcast.destroy()


def uniforms(ids, seed):
    key = ((seed + 1) * 0x9e3779b97f4a7c15) % 2**64
    z = np.asarray(ids, dtype=np.uint64) ^ np.uint64(key)
    z = (z ^ (z >> 30)) * np.uint64(0xbf58476d1ce4e5b9)
    z = (z ^ (z >> 27)) * np.uint64(0x94d049bb133111eb)
    z = z ^ (z >> 31)
    return ((z >> 11).astype(np.float64) + 0.5) / 2**53


def top_candidates(a, b, k):
    return sorted(a + b, key=lambda row: (row[0], row[1]))[:k]


def random_centers(points_rdd, k, seed):
    def partition(rows):
        best = []
        for ids, x in rows:
            priorities = -uniforms(ids, seed)
            indices = np.lexsort((ids, priorities))[:k]
            candidates = [(float(priorities[i]), int(ids[i]),
                           np.array(x[i], dtype=np.float64)) for i in indices]
            best = top_candidates(best, candidates, k)
        yield best

    chosen = points_rdd.mapPartitions(partition).treeReduce(
        lambda a, b: top_candidates(a, b, k))
    return np.array([row[2] for row in chosen])


def weighted_id(weights_rdd, rng):
    totals = np.array(weights_rdd.mapPartitions(
        lambda rows: [sum(float(w.sum()) for _, w in rows)]).collect())
    if totals.sum() == 0:
        return None
    partition_index = int(rng.choice(len(totals), p=totals / totals.sum()))
    point_seed = int(rng.integers(2**32))

    def selected(index, rows):
        if index != partition_index:
            return
        blocks = list(rows)
        ids = np.concatenate([ids for ids, _ in blocks])
        weights = np.concatenate([w for _, w in blocks])
        order = np.argsort(ids)
        ids, weights = ids[order], weights[order]
        rng = np.random.default_rng(point_seed)
        yield int(rng.choice(ids, p=weights / weights.sum()))

    return weights_rdd.mapPartitionsWithIndex(selected).first()


def initialize(points_rdd, k, seed, init):
    if init == "random":
        return random_centers(points_rdd, k, seed)
    if init != "k-means++":
        raise ValueError("Неизвестная инициализация")
    centers = [random_centers(points_rdd, 1, seed)[0]]
    rng = np.random.default_rng(seed)
    while len(centers) < k:
        broadcast = points_rdd.context.broadcast(np.array(centers))
        weights = (points_rdd.map(lambda row: (row[0], assign(row[1], broadcast.value)[1]))
                   .coalesce(k).persist())
        try:
            chosen_id = weighted_id(weights, rng)
        finally:
            weights.unpersist()
            broadcast.destroy()
        if chosen_id is None:
            centers.append(centers[0].copy())
            continue

        def selected(rows):
            for ids, x in rows:
                for i in np.flatnonzero(ids == chosen_id):
                    yield np.array(x[i], dtype=np.float64)

        centers.append(points_rdd.mapPartitions(selected).first())
    return np.array(centers)


def data_info(points_rdd):
    def inspect(block):
        ids, x = block
        if x.ndim != 2 or len(ids) != len(x):
            return 0, 0, 0, True
        return len(x), x.shape[1], x.shape[1], not bool(np.isfinite(x).all())

    def combine(a, b):
        return a[0] + b[0], min(a[1], b[1]), max(a[2], b[2]), a[3] or b[3]

    n, low, high, bad = points_rdd.map(inspect).fold((0, float("inf"), 0, False), combine)
    if not n:
        raise ValueError("Вход пуст")
    if bad or low != high or low == 0:
        raise ValueError("Неверная размерность или NaN/Inf")
    return n, high


def fit(points_rdd, k, seed=42, init="k-means++", max_iter=100, tol=1e-4,
        initial_centers=None):
    started = time.perf_counter()
    n, d = data_info(points_rdd)
    if not 1 <= k <= n or max_iter < 1 or tol < 0:
        raise ValueError("Неверные параметры K-Means")
    if initial_centers is None:
        centers = initialize(points_rdd, k, seed, init)
    else:
        centers = validate(initial_centers).copy()
    if centers.shape != (k, d):
        raise ValueError("Неверная форма центров")
    history, previous, reason = [], float("inf"), "max_iter"
    for iteration in range(1, max_iter + 1):
        count, sums, wcss = score(points_rdd, centers)
        if int(count.sum()) != n:
            raise RuntimeError("Сумма count не совпала с N")
        check_wcss(wcss, previous)
        new = update_centers(count, sums, centers)
        shift = float(np.linalg.norm(new - centers, axis=1).max())
        history.append(dict(iteration=iteration, WCSS=wcss, center_shift=shift,
                            elapsed_seconds=time.perf_counter() - started,
                            count=n, phase="assignment"))
        centers, previous = new, wcss
        if shift <= tol:
            reason = "tol"
            break
    count, _, wcss = score(points_rdd, centers)
    if int(count.sum()) != n:
        raise RuntimeError("Сумма count не совпала с N")
    check_wcss(wcss, previous)
    history.append(dict(iteration=iteration + 1, WCSS=wcss, center_shift=0.,
                        elapsed_seconds=time.perf_counter() - started,
                        count=n, phase="final_evaluation"))
    return KMeansResult(centers, history, wcss, iteration, reason)


def predict(points_rdd, centers):
    centers = np.asarray(centers, dtype=np.float64)

    def partition(rows):
        for ids, x in rows:
            labels, _ = assign(x, centers)
            yield from ((int(i), int(label)) for i, label in zip(ids, labels))

    return points_rdd.mapPartitions(partition)
