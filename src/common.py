"""Shared configuration, Spark session, CSV schema and utilities."""
import contextlib
import io
import json
import os
import statistics
import time
from datetime import date, datetime
from pathlib import Path

import yaml
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

ROOT = Path(__file__).resolve().parents[1]

with open(ROOT / "config" / "config.yaml") as f:
    CFG = yaml.safe_load(f)
PATH = {k: str(ROOT / v) for k, v in CFG["paths"].items()}


def get_spark(app_name):
    """SparkSession with the Delta Lake extension and catalog."""
    from delta import configure_spark_with_delta_pip

    builder = (SparkSession.builder.appName(app_name).master(CFG["spark"]["master"])
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    for key, value in CFG["spark"]["conf"].items():
        builder = builder.config(key, value)
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# Explicit schema in CSV column order; inspection_date is parsed with to_date() after loading.
RAW_SCHEMA = StructType([
    StructField("inspection_id", IntegerType()),
    StructField("dba_name", StringType()),
    StructField("aka_name", StringType()),
    StructField("license_no", LongType()),
    StructField("facility_type", StringType()),
    StructField("risk", StringType()),
    StructField("address", StringType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("zip", StringType()),
    StructField("inspection_date", StringType()),
    StructField("inspection_type", StringType()),
    StructField("results", StringType()),
    StructField("violations", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("location", StringType()),
    StructField("corrupt_record", StringType()),   # set by PERMISSIVE mode for malformed rows
])


def delta(*parts):
    return str(Path(PATH["delta"], *parts))


def parquet(name):
    return str(Path(PATH["parquet"], name))


# ------------------------------------------------------------------ output helpers
def _output_file(name):
    p = Path(PATH["results"], name)
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def save_json(name, obj):
    def conv(o):
        return o.isoformat() if isinstance(o, (date, datetime)) else str(o)
    _output_file(name + ".json").write_text(json.dumps(obj, indent=2, default=conv))


def save_plan(name, df):
    """Write df.explain("formatted") to results/plans/<name>.txt."""
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain("formatted")
    _output_file(f"plans/{name}.txt").write_text(buf.getvalue())


def rows(df, n=None):
    """Collect a small DataFrame as a list of dicts."""
    return [r.asDict() for r in (df.limit(n) if n else df).collect()]


def timed(action):
    """Median wall time (s) of the configured runs, after one warm-up run."""
    action()
    times = []
    for _ in range(CFG["benchmark"]["runs"]):
        t0 = time.perf_counter()
        action()
        times.append(time.perf_counter() - t0)
    return round(statistics.median(times), 3)


def folder_size(path, suffix=".parquet"):
    """(bytes, file count) of the data files under a folder."""
    size, count = 0, 0
    for root, _, files in os.walk(path):
        for fname in files:
            if fname.endswith(suffix):
                size += os.path.getsize(os.path.join(root, fname))
                count += 1
    return size, count


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)
