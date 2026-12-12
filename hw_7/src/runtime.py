import json
import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]


def config():
    return json.loads((ROOT / 'configs/experiment.json').read_text())


def save_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + '\n')


def session():
    c = config()
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    spark = (SparkSession.builder.master(c['master']).appName('homework07')
        .config('spark.driver.memory', c['driver_memory'])
        .config('spark.driver.bindAddress', '127.0.0.1')
        .config('spark.sql.shuffle.partitions', str(c['partitions']))
        .config('spark.default.parallelism', str(c['partitions']))
        .config('spark.sql.adaptive.enabled', 'false')
        .config('spark.ui.showConsoleProgress', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    return spark
