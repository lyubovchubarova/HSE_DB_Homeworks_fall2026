import numpy as np

from src.kmeans import assign


def silhouette(points_rdd, centers):
    k, d = centers.shape
    broadcast = points_rdd.context.broadcast(centers)

    def partition(rows):
        count, sums, squares = np.zeros(k), np.zeros((k, d)), np.zeros(k)
        for _, x in rows:
            x = x.astype(np.float64)
            labels, _ = assign(x, broadcast.value)
            count += np.bincount(labels, minlength=k)
            for j in range(k):
                group = x[labels == j]
                sums[j] += group.sum(axis=0)
                squares[j] += (group * group).sum()
        yield count, sums, squares

    def add(a, b):
        return tuple(x + y for x, y in zip(a, b))

    count, sums, squares = points_rdd.mapPartitions(partition).treeReduce(add)
    n = int(count.sum())
    if not 1 < np.count_nonzero(count) < n:
        broadcast.destroy()
        return None
    stats = points_rdd.context.broadcast((count, sums, squares))

    def values(rows):
        count, sums, squares = stats.value
        total, size = 0., 0
        for _, x in rows:
            x = x.astype(np.float64)
            labels, _ = assign(x, broadcast.value)
            distances = ((x * x).sum(axis=1)[:, None] * count[None, :]
                         - 2 * x @ sums.T + squares[None, :])
            np.maximum(distances, 0., out=distances)
            a = distances[np.arange(len(x)), labels] / np.maximum(count[labels] - 1, 1)
            distances /= np.maximum(count, 1)
            distances[:, count == 0] = np.inf
            distances[np.arange(len(x)), labels] = np.inf
            b = distances.min(axis=1)
            denominator = np.maximum(a, b)
            s = np.divide(b - a, denominator, out=np.zeros_like(a), where=denominator > 0)
            s[count[labels] <= 1] = 0.
            total += float(s.sum())
            size += len(s)
        yield total, size

    try:
        total, size = points_rdd.mapPartitions(values).treeReduce(
            lambda a, b: (a[0] + b[0], a[1] + b[1]))
        return total / size
    finally:
        broadcast.destroy()
        stats.destroy()


def stability(points_rdd, centers_a, centers_b):
    ka, kb = len(centers_a), len(centers_b)

    def partition(rows):
        matrix = np.zeros((ka, kb), dtype=np.int64)
        for _, x in rows:
            a, _ = assign(x, centers_a)
            b, _ = assign(x, centers_b)
            matrix += np.bincount(a * kb + b, minlength=ka * kb).reshape(ka, kb)
        yield matrix

    matrix = points_rdd.mapPartitions(partition).treeReduce(lambda a, b: a + b)
    choose2 = lambda x: float(np.sum(x * (x - 1) / 2))
    n = matrix.sum()
    if n < 2:
        return 1.
    pairs = n * (n - 1) / 2
    a, b = choose2(matrix.sum(axis=1)), choose2(matrix.sum(axis=0))
    expected, maximum = a * b / pairs, (a + b) / 2
    if maximum == expected:
        return 1.
    return (choose2(matrix) - expected) / (maximum - expected)
