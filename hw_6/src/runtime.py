import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def configuration():
    return json.loads((ROOT / "configs/experiment.json").read_text())

def save_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n")

def session(master=None, partitions=None, event_log=True):
    from pyspark.sql import SparkSession
    c = configuration()["resources"]
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    for key in ["OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "VECLIB_MAXIMUM_THREADS"]:
        os.environ[key] = "1"
    events = ROOT / "results/spark_events"
    events.mkdir(parents=True, exist_ok=True)
    builder = (SparkSession.builder.master(master or c["master"]).appName("homework06")
        .config("spark.driver.memory", c["driver_memory"])
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "true").config("spark.ui.port", "4040")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.retainedStages", "3000")
        .config("spark.sql.shuffle.partitions", str(partitions or c["partitions"]))
        .config("spark.default.parallelism", str(partitions or c["partitions"]))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.eventLog.enabled", str(event_log).lower())
        .config("spark.eventLog.dir", events.as_uri())
        .config("spark.eventLog.compress", "false"))
    for key in ["OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "VECLIB_MAXIMUM_THREADS"]:
        builder = builder.config("spark.executorEnv." + key, "1")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
