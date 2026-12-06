import argparse
import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from src.kmeans import assign


def quantiles(x):
    return {str(q): float(np.quantile(x, q)) for q in [.1, .5, .9, .99]}


def control_sample(control, size=5000):
    indices = np.random.default_rng(44).choice(len(control), min(size, len(control)), replace=False)
    return control["features"][indices]


def structure(x, centers, scale):
    x = np.asarray(x, dtype=np.float64) * scale
    centers = np.asarray(centers, dtype=np.float64) * scale
    n = len(x)
    labels, squared = assign(x, centers)
    norm2 = (x * x).sum(axis=1)
    neighbor5, neighbor64 = [], []
    for start in range(0, n, 256):
        distances = norm2[start:start + 256, None] + norm2[None, :] - 2 * x[start:start + 256] @ x.T
        np.maximum(distances, 0, out=distances)
        distances[np.arange(len(distances)), np.arange(start, start + len(distances))] = np.inf
        k5, k64 = min(5, n - 1) - 1, min(64, n - 1) - 1
        nearest = np.partition(distances, (k5, k64), axis=1)
        neighbor5.extend(np.sqrt(nearest[:, k5]))
        neighbor64.extend(np.sqrt(nearest[:, k64]))
    neighbor5, neighbor64 = np.array(neighbor5), np.array(neighbor64)
    rng = np.random.default_rng(42)
    a = rng.integers(n, size=10000)
    b = (a + rng.integers(1, n, size=10000)) % n
    pair_distances = np.linalg.norm(x[a] - x[b], axis=1)
    center_distances = np.linalg.norm(centers[:, None] - centers[None, :], axis=2)
    off_diagonal = center_distances[~np.eye(len(centers), dtype=bool)]
    clusters = []
    for j in range(len(centers)):
        used = labels == j
        clusters.append(dict(cluster=j, count=int(used.sum()),
                             radius_rms=float(np.sqrt(squared[used].mean())) if used.any() else None,
                             neighbor5_median=float(np.median(neighbor5[used])) if used.any() else None))
    return dict(n=n, dimensions=x.shape[1], clusters=clusters,
                center_radius_quantiles=quantiles(np.sqrt(squared)),
                neighbor_distance_quantiles=quantiles(neighbor5),
                neighbor64_distance_quantiles=quantiles(neighbor64),
                pair_distance_quantiles=quantiles(pair_distances),
                pair_distance_cv=float(pair_distances.std() / pair_distances.mean()),
                center_distance_min=float(off_diagonal.min()) if len(off_diagonal) else None,
                center_distance_max=float(off_diagonal.max()) if len(off_diagonal) else None)


def read_csv(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def plot_tables():
    output = Path("results/figures")
    output.mkdir(exist_ok=True)
    plt.rcParams.update({"font.size": 11, "figure.figsize": (7, 4)})
    rows = read_csv("results/elbow.csv")
    ks = sorted({int(r["k"]) for r in rows})
    groups = [[float(r["wcss"]) for r in rows if int(r["k"]) == k] for k in ks]
    fig, ax = plt.subplots()
    ax.errorbar(ks, [np.mean(g) for g in groups], yerr=[np.std(g) for g in groups], marker="o", capsize=4)
    ax.set(xlabel="k", ylabel="WCSS", title="Локоть: среднее и разброс по пяти seed")
    ax.grid(alpha=.2)
    fig.tight_layout(); fig.savefig(output / "elbow.png", dpi=160); plt.close(fig)
    rows = read_csv("results/initialization.csv")
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.5))
    for ax, field, title in zip(axes, ["wcss", "iterations", "fit_seconds"], ["WCSS", "Итерации", "Обучение, с"]):
        groups = [[float(r[field]) for r in rows if r["init"] == name] for name in ["random", "k-means++"]]
        ax.boxplot(groups, tick_labels=["random", "k-means++"])
        ax.set_title(title); ax.grid(axis="y", alpha=.2)
        if field == "wcss":
            ax.set_ylim(0, max(max(g) for g in groups) * 1.05)
            ax.ticklabel_format(axis="y", style="sci", scilimits=(6, 6), useOffset=False)
    fig.tight_layout(); fig.savefig(output / "initialization.png", dpi=160); plt.close(fig)
    rows = read_csv("results/silhouette.csv")
    ks = sorted({int(r["k"]) for r in rows})
    groups = [[float(r["silhouette"]) for r in rows if int(r["k"]) == k] for k in ks]
    fig, ax = plt.subplots()
    ax.bar([str(k) for k in ks], [np.mean(g) for g in groups], yerr=[np.std(g) for g in groups], capsize=4)
    ax.set(xlabel="k", ylabel="Силуэт (квадрат евклидова расстояния)", title="Одна выборка, 5 000 документов")
    fig.tight_layout(); fig.savefig(output / "silhouette.png", dpi=160); plt.close(fig)
    rows = read_csv("results/history.csv")
    fig, ax = plt.subplots()
    ax.plot([int(r["iteration"]) for r in rows], [float(r["WCSS"]) for r in rows], marker=".")
    ax.set(xlabel="Итерация", ylabel="WCSS", title="История основного запуска")
    ax.grid(alpha=.2)
    fig.tight_layout(); fig.savefig(output / "history.png", dpi=160); plt.close(fig)
    rows = read_csv("results/comparison.csv")
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.5))
    for ax, metric, title in zip(axes, ["fit", "predict"], ["Обучение, с", "Назначение, с"]):
        ax.bar([r["implementation"] for r in rows], [float(r[metric + "_mean"]) for r in rows],
               yerr=[float(r[metric + "_std"]) for r in rows], capsize=4)
        ax.set_title(title); ax.grid(axis="y", alpha=.2)
    fig.tight_layout(); fig.savefig(output / "comparison.png", dpi=160); plt.close(fig)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default=str(Path.home() / ".cache/homework05/data"))
    args = parser.parse_args()
    metadata = json.loads((Path(args.data) / "metadata.json").read_text())
    centers = np.array(json.loads(Path("results/centers.json").read_text()))
    control = np.load("results/control.npy", allow_pickle=False)
    details = structure(control_sample(control), centers, metadata["scale"])
    Path("results/structure.json").write_text(json.dumps(details, indent=2))
    plot_tables()
    print("Графики сохранены")


if __name__ == "__main__":
    main()
