import os
from pathlib import Path
import sys

import numpy as np
from pyspark.sql import SparkSession


def session(threads=4):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["OPENBLAS_NUM_THREADS"] = "1"
    os.environ["OMP_NUM_THREADS"] = "1"
    os.environ["PYTHONPATH"] = str(Path.cwd()) + os.pathsep + os.environ.get("PYTHONPATH", "")
    spark = (SparkSession.builder.master(f"local[{threads}]").appName("homework05")
             .config("spark.driver.memory", "3g")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.default.parallelism", "8")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def make_blocks(rows):
    ids, values = [], []
    for row in rows:
        ids.append(row.id)
        values.append(row.features)
        if len(ids) == 4096:
            yield np.array(ids, dtype=np.int64), np.array(values, dtype=np.float32)
            ids, values = [], []
    if ids:
        yield np.array(ids, dtype=np.int64), np.array(values, dtype=np.float32)
