import argparse
import time
from pyspark.sql import functions as F
from pyspark.ml.functions import array_to_vector
from src.runtime import ROOT, configuration, save_json, session

FEATURES = ["x1", "x2", "x3", "x4", "x5"]

def generate(spark, n=10_000_000, partitions=8):
    data = spark.range(n).repartition(partitions)
    for name in FEATURES + ["noise"]:
        value = F.pmod(F.xxhash64("id", F.lit(name)), F.lit(1_000_000)) / F.lit(1_000_000.0)
        data = data.withColumn(name, value)
    score = 2*F.col("x1") - 1.3*F.col("x2") + F.sin(6*F.col("x3"))
    score += .8*F.col("x4")*F.col("x5") + .4*(F.col("noise")-.5)
    return (data.withColumn("label", (score > .7).cast("double"))
        .withColumn("split", F.pmod(F.xxhash64("id", F.lit("split")), F.lit(100))))

def split_data(frame):
    return {"train": frame.where("split < 70").drop("split"),
            "validation": frame.where("split >= 70 AND split < 85").drop("split"),
            "test": frame.where("split >= 85").drop("split")}

def prepare(spark):
    c = configuration()
    start = time.perf_counter()
    data = generate(spark, c["data"]["n"], c["resources"]["partitions"]).cache()
    rows = data.groupBy("split", "label").count().collect()
    profile = {}
    for name, low, high in [("train",0,70),("validation",70,85),("test",85,100)]:
        total = sum(r['count'] for r in rows if low <= r['split'] < high)
        pos = sum(r['count'] for r in rows if low <= r['split'] < high and r['label'] == 1)
        profile[name] = dict(rows=total, positives=pos, positive_fraction=pos/total)
    total = sum(v['rows'] for v in profile.values())
    if total != c["data"]["n"]:
        raise ValueError("Wrong generated row count")
    train = split_data(data)["train"]
    stats = train.agg(*[f(F.col(name)).alias(name+suffix)
        for name in FEATURES for f,suffix in [(F.mean,"_mean"),(F.stddev_pop,"_std")]]).first().asDict()
    means = [stats[name+"_mean"] for name in FEATURES]
    stds = [stats[name+"_std"] for name in FEATURES]
    vector = array_to_vector(F.array(*[(F.col(name)-means[i])/stds[i] for i,name in enumerate(FEATURES)]))
    ready = data.select("id", "label", "split", vector.alias("features"))
    ready.write.mode("overwrite").parquet(str(ROOT / "data/ready"))
    save_json(ROOT / "results/preprocessing.json", dict(features=FEATURES, mean=means, std=stds, fit_split="train"))
    save_json(ROOT / "results/data_profile.json", dict(
        total_rows=total, parts=profile, schema_version=c['data']['schema_version'],
        schema=ready.schema.jsonValue(), seed=c['data']['seed'],
        generation="xxhash64(id, feature_name), Spark xxhash64 seed 42, pmod 1000000 / 1000000",
        label="2*x1 - 1.3*x2 + sin(6*x3) + 0.8*x4*x5 + 0.4*(noise-0.5) > 0.7",
        split="pmod(xxhash64(id, 'split'),100): <70 / [70,85) / >=85",
        identity="id = integers 0..9999999, unique by spark.range; disjoint split conditions",
        source=c['data']['source'], prepare_seconds=time.perf_counter()-start))
    data.unpersist(blocking=True)
    print("Prepared", total, "rows", profile, flush=True)

def load(spark):
    frame = spark.read.parquet(str(ROOT / "data/ready"))
    parts = split_data(frame.repartition(configuration()["resources"]["partitions"]))
    for frame in parts.values():
        frame.cache()
        frame.count()
    return parts

if __name__ == "__main__":
    spark = session()
    try:
        prepare(spark)
    finally:
        spark.stop()
