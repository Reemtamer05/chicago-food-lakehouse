"""Section 5: date-based incremental loads and query optimizations."""
import shutil

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from cleaning import to_silver
from common import CFG, delta, folder_size, get_spark, log, parquet, rows, save_json, save_plan, timed

spark = get_spark("s4-incremental")
shutil.rmtree(delta("incremental"), ignore_errors=True)
target = delta("incremental", "silver")
ev = {"batches": CFG["incremental"]["batches"], "steps": []}


def read_batch(start, end):
    """One date range from Parquet, cleaned with the Silver rules."""
    source = (spark.read.parquet(parquet(CFG["parquet"]["main_codec"]))
              .filter((F.col("inspection_date") >= start) & (F.col("inspection_date") < end))
              .withColumn("ingested_at", F.current_timestamp()))
    silver_rows, _ = to_silver(source)
    return silver_rows


def load_batch(number, start, end, label):
    batch = read_batch(start, end)
    if not DeltaTable.isDeltaTable(spark, target):
        # first batch = initial load
        batch.write.format("delta").partitionBy("inspection_year").save(target)
        mode = "initial load"
    else:
        # next batches = MERGE on the business key, so a rerun cannot add a row twice
        (DeltaTable.forPath(spark, target).alias("t")
            .merge(batch.alias("s"), "t.inspection_id = s.inspection_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
        mode = "MERGE"
    commit = DeltaTable.forPath(spark, target).history(1).collect()[0]
    metrics = commit["operationMetrics"]
    table = spark.read.format("delta").load(target)
    step = {"step": label, "batch": number, "dates": f"{start} .. {end}", "mode": mode,
            "batch_rows": batch.count(), "delta_version": commit["version"],
            "inserted": int(metrics.get("numTargetRowsInserted", metrics.get("numOutputRows", 0))),
            "updated": int(metrics.get("numTargetRowsUpdated", 0)),
            "table_rows": table.count(),
            "distinct_ids": table.select("inspection_id").distinct().count()}
    ev["steps"].append(step)
    spark.createDataFrame([step]).withColumn("logged_at", F.current_timestamp()) \
         .write.format("delta").mode("append").save(delta("incremental", "batch_log"))
    log(f"{label}: {mode} batch={step['batch_rows']:,} inserted={step['inserted']:,} "
        f"updated={step['updated']:,} table={step['table_rows']:,}")


# ====================================================================== incremental processing
batches = CFG["incremental"]["batches"]
for i, (start, end) in enumerate(batches, 1):
    load_batch(i, start, end, f"batch {i}")
load_batch(2, *batches[1], "RERUN batch 2")          # reruns must not create duplicates
load_batch(3, *batches[2], "RERUN batch 3")

final = spark.read.format("delta").load(target)
ev["final"] = {"rows": final.count(),
               "duplicate_ids": final.groupBy("inspection_id").count().filter("count > 1").count()}

# control: a plain append of the same batch twice duplicates every row
naive = delta("incremental", "plain_append")
for _ in range(2):
    read_batch(*batches[1]).write.format("delta").mode("append").save(naive)
plain = spark.read.format("delta").load(naive)
ev["plain_append_twice"] = {"rows": plain.count(), "distinct_ids": plain.select("inspection_id").distinct().count()}
log(f"Final: {ev['final']} | plain append twice: {ev['plain_append_twice']}")

# ====================================================================== optimization 1: partition pruning
year = CFG["benchmark"]["analysis_year"]
spark.read.parquet(parquet("no_partition")).createOrReplaceTempView("inspections_flat")
spark.read.parquet(parquet(CFG["parquet"]["main_codec"])).createOrReplaceTempView("inspections_by_year")
pruning_sql = """
    SELECT facility_type, COUNT(*) AS fails
    FROM {table}
    WHERE inspection_year = %d AND results = 'Fail'
    GROUP BY facility_type ORDER BY fails DESC""" % year
before = spark.sql(pruning_sql.format(table="inspections_flat"))       # must read every file
after = spark.sql(pruning_sql.format(table="inspections_by_year"))     # reads one year folder
save_plan("s4_pruning_before", before)
save_plan("s4_pruning_after", after)
ev["pruning"] = {
    "before_s": timed(lambda: spark.sql(pruning_sql.format(table="inspections_flat")).collect()),
    "after_s": timed(lambda: spark.sql(pruning_sql.format(table="inspections_by_year")).collect()),
    "files_before": folder_size(parquet("no_partition"))[1],
    "files_after": folder_size(parquet(CFG["parquet"]["main_codec"]) + f"/inspection_year={year}")[1],
}

# ====================================================================== optimization 2: broadcast join
spark.read.format("delta").load(delta("silver_violations")).createOrReplaceTempView("silver_violations")
spark.read.format("delta").load(delta("gold", "violation_summary")).createOrReplaceTempView("violation_summary")
spark.sql("""SELECT violation_number, max_by(violation_description, inspections_cited) AS violation_name
             FROM violation_summary GROUP BY violation_number""").createOrReplaceTempView("violation_dim")
ev["join_sizes"] = {"fact_rows": spark.table("silver_violations").count(),
                    "dim_rows": spark.table("violation_dim").count()}

join_sql = """
    SELECT {hint} d.violation_name, COUNT(*) AS times_cited_in_failed_inspections
    FROM silver_violations v JOIN violation_dim d ON v.violation_number = d.violation_number
    WHERE v.results = 'Fail'
    GROUP BY d.violation_name ORDER BY times_cited_in_failed_inspections DESC LIMIT 10"""

# before: automatic broadcast switched off -> Spark uses a sort-merge join (shuffles both sides)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
before = spark.sql(join_sql.format(hint=""))
# after: BROADCAST hint -> the small table is copied to every executor, no shuffle of the big table
after = spark.sql(join_sql.format(hint="/*+ BROADCAST(d) */"))
save_plan("s4_join_before", before)
save_plan("s4_join_after", after)
ev["broadcast"] = {"before_s": timed(lambda: spark.sql(join_sql.format(hint="")).collect()),
                   "after_s": timed(lambda: spark.sql(join_sql.format(hint="/*+ BROADCAST(d) */")).collect()),
                   "result": rows(after)}
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")
log(f"Pruning: {ev['pruning']} | Broadcast: before {ev['broadcast']['before_s']}s after {ev['broadcast']['after_s']}s")

save_json("s4", ev)
log("Section 5 done")
spark.stop()
