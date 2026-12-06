import argparse
import csv
import json
import os
from pathlib import Path
import platform
import sys
import threading
import time

import numpy as np
import psutil
from pyspark import StorageLevel
from pyspark.ml.clustering import KMeans
from pyspark.ml.functions import array_to_vector
from pyspark.sql import functions as F
import yaml

from src.kmeans import assign, fit, score, predict
from src.metrics import silhouette, stability
from src.runtime import session, make_blocks


def write_csv(path, rows):
    if not rows:
        return
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def schedule(seeds, repeats=3):
    jobs = [dict(implementation=name, seed=seeds[0], repeat=0, warmup=True)
            for name in ["own", "mllib"]]
    for i, seed in enumerate(seeds):
        for repeat in range(1, repeats + 1):
            names = ["own", "mllib"] if (i + repeat) % 2 else ["mllib", "own"]
            jobs.extend(dict(implementation=name, seed=seed, repeat=repeat, warmup=False)
                        for name in names)
    return jobs


def candidate_pair(rows):
    xs = np.array([r["k"] for r in rows], dtype=float)
    values = np.array([r["wcss"] for r in rows])
    xn = (xs - xs[0]) / (xs[-1] - xs[0])
    yn = (values - values[-1]) / (values[0] - values[-1])
    index = int(np.argmax(1 - xn - yn))
    if index in [0, len(rows) - 1]:
        index = len(rows) // 2
    elbow = rows[index]
    base = elbow["k"]
    if elbow["silhouette"] < 0:
        base = max(rows, key=lambda row: row["silhouette"])["k"]
    return dict(elbow_candidate=int(elbow["k"]), compared_k=[int(base), int(base) + 1],
                elbow_silhouette=elbow["silhouette"], fallback=base != elbow["k"])


def summarize(rows):
    result = []
    for name in sorted({r["implementation"] for r in rows}):
        group = [r for r in rows if r["implementation"] == name and not r["warmup"]]
        if not group:
            continue
        row = dict(implementation=name, runs=len(group))
        for field in ["fit_seconds", "predict_seconds", "prepare_seconds", "wcss",
                      "silhouette", "iterations"]:
            values = [r[field] for r in group if r[field] is not None]
            key = field.replace("_seconds", "")
            row[key + "_mean"] = float(np.mean(values)) if values else None
            row[key + "_std"] = float(np.std(values)) if values else None
        row["peak_memory_mb"] = max(r["peak_memory_mb"] for r in group)
        result.append(row)
    return result


def assignment_summary(points_rdd, centers):
    broadcast = points_rdd.context.broadcast(centers)

    def partition(rows):
        count = np.zeros(len(centers), dtype=np.int64)
        for _, x in rows:
            labels, _ = assign(x, broadcast.value)
            count += np.bincount(labels, minlength=len(centers))
        yield count

    try:
        count = points_rdd.mapPartitions(partition).treeReduce(lambda a, b: a + b)
        return {"count": int(count.sum()), "cluster_counts": count.tolist()}
    finally:
        broadcast.destroy()


class Memory:
    def __enter__(self):
        self.peak = 0
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.measure, daemon=True)
        self.thread.start()
        return self

    def measure(self):
        process = psutil.Process()
        while not self.stop.is_set():
            total = 0
            for p in [process] + process.children(recursive=True):
                try:
                    total += p.memory_info().rss
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            self.peak = max(self.peak, total / 1024**2)
            self.stop.wait(.05)

    def __exit__(self, *args):
        self.stop.set()
        self.thread.join()


def load_data(spark, metadata, partitions):
    started = time.perf_counter()
    frame = (spark.read.parquet(metadata["work"]).repartition(partitions)
             .select("id", array_to_vector("features").alias("features"))
             .persist(StorageLevel.MEMORY_AND_DISK))
    n = frame.count()
    blocks = frame.rdd.mapPartitions(make_blocks).persist(StorageLevel.MEMORY_AND_DISK)
    assert blocks.map(lambda block: len(block[0])).sum() == n
    sample = (frame.where(F.col("id").isin(metadata["sample_ids"]))
              .rdd.mapPartitions(make_blocks).persist(StorageLevel.MEMORY_AND_DISK))
    assert sample.map(lambda block: len(block[0])).sum() == len(metadata["sample_ids"])
    return frame, blocks, sample, time.perf_counter() - started


def run_one(frame, blocks, sample, metadata, config, stage, k, seed,
            implementation="own", init="k-means++", repeat=1, warmup=False,
            prepare_seconds=0.):
    params = dict(stage=stage, k=k, seed=seed, implementation=implementation,
                  init=init, repeat=repeat, warmup=warmup, max_iter=config["max_iter"],
                  tol=config["tol"], partitions=config["partitions"],
                  source_sha256=metadata["source_sha256"], threads=config["threads"])
    key = f"{stage}_{implementation}_{init}_k{k}_seed{seed}_r{repeat}"
    path = Path("results/runs") / f"{key}.json"
    print(f"START {stage} {implementation} k={k} seed={seed} {init} repeat={repeat}", flush=True)
    with Memory() as memory:
        started = time.perf_counter()
        if implementation == "own":
            model = fit(blocks, k, seed=seed, init=init,
                        max_iter=config["max_iter"], tol=config["tol"])
            centers, iterations = model.centers, model.n_iter
            history, reason = model.history, model.stop_reason
        else:
            model = KMeans(k=k, seed=seed, initMode="random", maxIter=config["max_iter"],
                           tol=config["tol"], distanceMeasure="euclidean").fit(frame)
            centers = np.array(model.clusterCenters())
            iterations = model.summary.numIter
            history, reason = [], "spark"
        fit_seconds = time.perf_counter() - started
        started = time.perf_counter()
        if implementation == "own":
            predictions = assignment_summary(blocks, centers)
        else:
            counts = model.transform(frame).groupBy("prediction").count().collect()
            cluster_counts = [0] * k
            for row in counts:
                cluster_counts[row.prediction] = row["count"]
            predictions = dict(count=sum(cluster_counts), cluster_counts=cluster_counts)
        predict_seconds = time.perf_counter() - started
    if predictions["count"] != metadata["work_rows"]:
        raise RuntimeError("Предсказания потеряли строки")
    wcss = score(blocks, centers)[2]
    value = silhouette(sample, centers)
    record = dict(params, n=metadata["work_rows"], d=metadata["dimensions"],
                  fit_seconds=fit_seconds, predict_seconds=predict_seconds,
                  prepare_seconds=prepare_seconds, wcss=wcss, silhouette=value,
                  iterations=iterations, stop_reason=reason, peak_memory_mb=memory.peak)
    result = dict(record=record, centers=centers.tolist(), history=history,
                  cluster_counts=predictions["cluster_counts"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2))
    print(f"DONE WCSS={wcss:.3f} silhouette={value} fit={fit_seconds:.2f}s", flush=True)
    return result


def all_records():
    return [json.loads(p.read_text())["record"] for p in sorted(Path("results/runs").glob("*.json"))]


def save_results():
    records = all_records()
    write_csv("results/raw_measurements.csv", records)
    measured = [r for r in records if r["stage"] == "benchmark"]
    if measured:
        comparison = summarize(measured)
        example = measured[0]
        for row in comparison:
            row.update({name: example[name] for name in ["n", "d", "k", "partitions", "tol", "max_iter"]})
        write_csv("results/comparison.csv", comparison)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["selection", "benchmark", "run"])
    parser.add_argument("--data", default=str(Path.home() / ".cache/homework05/data"))
    args = parser.parse_args()
    config = yaml.safe_load(Path("configs/experiments.yaml").read_text())
    metadata = json.loads((Path(args.data) / "metadata.json").read_text())
    spark = session(config["threads"])
    frame, blocks, sample, load_seconds = load_data(spark, metadata, config["partitions"])
    environment = dict(python=sys.version.split()[0], spark=spark.version,
                       java=spark.sparkContext._jvm.java.lang.System.getProperty("java.runtime.version"),
                       platform=platform.platform(), cpu_count=os.cpu_count(),
                       ram_gb=psutil.virtual_memory().total / 1024**3,
                       master=spark.sparkContext.master, partitions=blocks.getNumPartitions(),
                       driver_memory=spark.sparkContext.getConf().get("spark.driver.memory"),
                       load_seconds=load_seconds, source_prepare_seconds=metadata["prepare_seconds"],
                       memory_method="Peak sum of RSS: Python driver, JVM and all child workers; 50 ms sampling")
    Path("results/environment.json").write_text(json.dumps(environment, indent=2))
    prepare_seconds = metadata["prepare_seconds"] + load_seconds
    run = lambda **kw: run_one(frame, blocks, sample, metadata, config,
                               prepare_seconds=prepare_seconds, **kw)
    try:
        if args.stage == "selection":
            selection = []
            for k in config["k_values"]:
                for seed in config["seeds"]:
                    selection.append(run(stage="selection", k=k, seed=seed))
                    save_results()
            write_csv("results/elbow.csv", [r["record"] for r in selection])
            means = []
            for k in config["k_values"]:
                rows = [r["record"] for r in selection if r["record"]["k"] == k]
                means.append(dict(k=k, wcss=float(np.mean([r["wcss"] for r in rows])),
                                  silhouette=float(np.mean([r["silhouette"] for r in rows]))))
            proposal = candidate_pair(means)
            candidates = proposal["compared_k"]
            nearby = [r for r in selection if r["record"]["k"] in candidates]
            for k in candidates:
                if k not in config["k_values"]:
                    for seed in config["seeds"]:
                        nearby.append(run(stage="selection", k=k, seed=seed))
                        save_results()
            write_csv("results/silhouette.csv", [r["record"] for r in nearby])
            candidate_means = {k: np.mean([r["record"]["silhouette"] for r in nearby
                                           if r["record"]["k"] == k]) for k in candidates}
            chosen = max(candidates, key=lambda k: candidate_means[k])
            choice = dict(k=chosen, **proposal,
                          silhouette_means={str(k): float(v) for k, v in candidate_means.items()},
                          rule="Elbow; if its silhouette is negative use best grid silhouette; compare adjacent k")
            Path("results/choice.json").write_text(json.dumps(choice, indent=2))
            initializations = [r for r in nearby if r["record"]["k"] == chosen]
            for seed in config["seeds"]:
                initializations.append(run(stage="initialization", k=chosen, seed=seed, init="random"))
                save_results()
            write_csv("results/initialization.csv", [r["record"] for r in initializations])
            comparisons = []
            for k in candidates:
                models = [r for r in nearby if r["record"]["k"] == k]
                for i, a in enumerate(models):
                    for b in models[i + 1:]:
                        comparisons.append(dict(k=k, seed_a=a["record"]["seed"], seed_b=b["record"]["seed"],
                            ari=stability(sample, np.array(a["centers"]), np.array(b["centers"]))))
            write_csv("results/stability.csv", comparisons)
        if args.stage == "benchmark":
            chosen = json.loads(Path("results/choice.json").read_text())["k"]
            for job in schedule(config["seeds"], config["repeats"]):
                run(stage="benchmark", k=chosen, init="random", **job)
                save_results()
        if args.stage == "run":
            chosen = json.loads(Path("results/choice.json").read_text())["k"]
            result = run(stage="main", k=chosen, seed=config["seeds"][0])
            centers = np.array(result["centers"])
            Path("results/centers.json").write_text(json.dumps(result["centers"], indent=2))
            write_csv("results/history.csv", result["history"])
            predictions = predict(blocks, centers)
            spark.createDataFrame(predictions, "id long, prediction int").write.mode("overwrite").parquet(
                str(Path(args.data) / "predictions"))
            Path("results/cluster_sizes.json").write_text(json.dumps(result["cluster_counts"]))
        save_results()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
