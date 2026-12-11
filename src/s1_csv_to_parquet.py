"""Section 2: CSV with an explicit schema -> partitioned Parquet; codec and CSV vs Parquet query comparison."""
import json
import os
import time
from pathlib import Path

from pyspark.sql import functions as F

from common import CFG, PATH, RAW_SCHEMA, folder_size, get_spark, log, parquet, rows, save_json, save_plan, timed

spark = get_spark("s1-csv-to-parquet")
year = CFG["benchmark"]["analysis_year"]
out = {}


def load_csv():
    raw = spark.read.csv(
        PATH["raw_csv"],
        schema=RAW_SCHEMA,
        header=True,
        multiLine=True,                 # violation text may contain quoted line breaks
        escape='"',
        mode="PERMISSIVE",
        columnNameOfCorruptRecord="corrupt_record",
    )
    df = (raw.withColumn("inspection_date", F.to_date("inspection_date", "MM/dd/yyyy"))
             .withColumn("inspection_year", F.year("inspection_date")))
    if CFG["dataset"]["subset_start_date"]:
        df = df.filter(F.col("inspection_date") >= CFG["dataset"]["subset_start_date"])
    if CFG["dataset"]["subset_end_date"]:
        df = df.filter(F.col("inspection_date") <= CFG["dataset"]["subset_end_date"])
    return df


# ---------------------------------------------------------------- load and profile
df = load_csv().cache()
out["schema"] = df._jdf.schema().treeString()
out["profile"] = df.agg(
    F.count("*").alias("rows"),
    F.countDistinct("inspection_id").alias("distinct_ids"),
    F.min("inspection_date").alias("min_date"),
    F.max("inspection_date").alias("max_date"),
    F.sum(F.col("inspection_date").isNull().cast("int")).alias("missing_dates"),
    F.sum(F.col("corrupt_record").isNotNull().cast("int")).alias("malformed_rows"),
).collect()[0].asDict()
out["rows_per_year"] = rows(df.groupBy("inspection_year").count().orderBy("inspection_year"))
out["results_values"] = rows(df.groupBy("results").count().orderBy(F.desc("count")))
meta = Path(PATH["download_metadata"])
out["download"] = json.loads(meta.read_text()) if meta.exists() else None
out["subset"] = [CFG["dataset"]["subset_start_date"], CFG["dataset"]["subset_end_date"]]
p = out["profile"]
log(f"Loaded {p['rows']:,} rows ({p['min_date']} .. {p['max_date']})")

# ---------------------------------------------------------------- Parquet, one copy per codec
storage = [{"format": "CSV", "codec": "none", "MB": round(os.path.getsize(PATH["raw_csv"]) / 1e6, 1),
            "files": 1, "write_s": None}]
for codec in CFG["parquet"]["codecs"]:
    t0 = time.perf_counter()
    (df.repartition("inspection_year")              # one file per year partition
       .write.mode("overwrite")
       .partitionBy("inspection_year")
       .option("compression", codec)
       .parquet(parquet(codec)))
    seconds = round(time.perf_counter() - t0, 1)
    size, files = folder_size(parquet(codec))
    storage.append({"format": "Parquet", "codec": codec, "MB": round(size / 1e6, 1), "files": files, "write_s": seconds})
    log(f"parquet/{codec}: {size / 1e6:,.1f} MB in {files} files")

# non-partitioned copy for the partition-pruning comparison in Section 5
df.repartition(8).write.mode("overwrite").option("compression", "snappy").parquet(parquet("no_partition"))
out["storage"] = storage
df.unpersist()

# ---------------------------------------------------------------- same SQL on CSV and Parquet
load_csv().createOrReplaceTempView("inspections_csv")
for codec in CFG["parquet"]["codecs"]:
    spark.read.parquet(parquet(codec)).createOrReplaceTempView(f"inspections_{codec}")
tables = ["inspections_csv"] + [f"inspections_{c}" for c in CFG["parquet"]["codecs"]]

QUERIES = {
    "Q1_results_in_year": f"""
        SELECT results, COUNT(*) AS n
        FROM {{t}} WHERE inspection_year = {year}
        GROUP BY results ORDER BY n DESC""",
    "Q2_fail_rate_by_facility": """
        SELECT facility_type, COUNT(*) AS n,
               ROUND(AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END), 4) AS fail_rate
        FROM {t}
        GROUP BY facility_type ORDER BY n DESC, facility_type LIMIT 10""",
    "Q3_top_fail_zips_3y": f"""
        SELECT zip, COUNT(*) AS fails
        FROM {{t}} WHERE inspection_year BETWEEN {year - 2} AND {year} AND results = 'Fail'
        GROUP BY zip ORDER BY fails DESC, zip LIMIT 10""",
}

timings, results = [], {}
for name, sql in QUERIES.items():
    answers = []
    for t in tables:
        query = sql.format(t=t)
        seconds = timed(lambda: spark.sql(query).collect())
        answers.append(sorted(map(str, spark.sql(query).collect())))
        timings.append({"query": name, "table": t, "median_s": seconds})
        log(f"{name} on {t}: {seconds}s")
        if t in ("inspections_csv", f"inspections_{CFG['parquet']['main_codec']}"):
            save_plan(f"s1_{name}_{t}", spark.sql(query))
    results[name] = {"rows": rows(spark.sql(sql.format(t="inspections_csv"))),
                     "same_on_all_tables": all(a == answers[0] for a in answers)}
out["timings"] = timings
out["query_results"] = results
save_json("s1", out)
log("Section 2 done")
spark.stop()
