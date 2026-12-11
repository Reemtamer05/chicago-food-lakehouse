"""Section 3: Bronze, Silver and Gold Delta tables, data quality and Delta Lake operations."""
import shutil

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from cleaning import CRITICAL_RULES, OUTCOMES, WARNING_RULES, clean, split_valid_invalid, SILVER_COLUMNS
from common import CFG, delta, get_spark, log, parquet, rows, save_json

spark = get_spark("s2-lakehouse")
for folder in ["bronze", "silver", "silver_violations", "quarantine", "dq_results", "gold", "demo"]:
    shutil.rmtree(delta(folder), ignore_errors=True)          # start clean on every run
ev = {}


def history(path):
    return rows(DeltaTable.forPath(spark, path).history()
                .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
                .orderBy("version"))


def error_line(e):
    """The meaningful line of a Spark/Delta error message."""
    lines = [x.strip() for x in str(e).splitlines() if x.strip()]
    for key in ("[DELTA", "Exception:", "["):
        for x in lines:
            if key in x and not x.startswith("at "):
                return x[:400]
    return lines[0][:400] if lines else type(e).__name__


# ====================================================================== BRONZE
bronze = (spark.read.parquet(parquet(CFG["parquet"]["main_codec"]))
          .withColumn("ingested_at", F.current_timestamp())
          .withColumn("source_file", F.col("_metadata.file_path")))
bronze.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(delta("bronze"))
bronze = spark.read.format("delta").load(delta("bronze"))
ev["bronze_rows"] = bronze.count()
ev["bronze_schema"] = bronze._jdf.schema().treeString()
log(f"Bronze: {ev['bronze_rows']:,} rows")

# ====================================================================== SILVER
cleaned = clean(bronze).cache()
valid, invalid = split_valid_invalid(cleaned)
silver = valid.dropDuplicates(["inspection_id"]).select(SILVER_COLUMNS)      # duplicates removed
silver.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(delta("silver"))
invalid.write.format("delta").mode("overwrite").save(delta("quarantine"))     # kept for review
silver = spark.read.format("delta").load(delta("silver"))
quarantine = spark.read.format("delta").load(delta("quarantine"))
n_valid = valid.count()
ev["silver"] = {"bronze_rows": ev["bronze_rows"], "quarantined": quarantine.count(), "valid": n_valid,
                "duplicates_removed": n_valid - silver.count(), "silver_rows": silver.count()}
ev["silver_schema"] = silver._jdf.schema().treeString()
ev["cleaning_examples"] = {
    "risk": rows(silver.groupBy("risk", "risk_level", "risk_category").count().orderBy(F.desc("count"))),
    "results": rows(silver.groupBy("results").count().orderBy(F.desc("count"))),
}
log(f"Silver: {ev['silver']}")

# ---------------------------------------------------------------------- data quality results
dq_rows = []
for name, condition in CRITICAL_RULES.items():
    dq_rows.append((name, "critical -> quarantine", cleaned.filter(condition).count()))
for name, condition in WARNING_RULES.items():
    dq_rows.append((name, "warning -> kept", silver.filter(condition).count()))
dq = (spark.createDataFrame(dq_rows, ["rule", "action", "failed_rows"])
      .withColumn("checked_at", F.current_timestamp()))
dq.write.format("delta").mode("overwrite").save(delta("dq_results"))
ev["dq_results"] = [{"rule": r, "action": a, "failed_rows": n,
                     "condition": CRITICAL_RULES.get(r) or WARNING_RULES.get(r)} for r, a, n in dq_rows]
ev["quarantine_sample"] = rows(quarantine.select("inspection_id", "dba_name", "inspection_date", "results",
                                                 "dq_failed_rules"), 10)
cleaned.unpersist()

# ---------------------------------------------------------------------- constraint
spark.sql(f"""ALTER TABLE delta.`{delta('silver')}`
              ADD CONSTRAINT valid_risk_level CHECK (risk_level IS NULL OR risk_level BETWEEN 1 AND 3)""")
bad_row = silver.limit(1).withColumn("risk_level", F.lit(7))
try:
    bad_row.write.format("delta").mode("append").save(delta("silver"))
    constraint_result = "bad row was accepted (unexpected)"
except Exception as e:
    constraint_result = error_line(e)
ev["constraint"] = {"error": constraint_result,
                    "rows_after": spark.read.format("delta").load(delta("silver")).count()}
log(f"Constraint test: {constraint_result[:150]}")

# ---------------------------------------------------------------------- violations (parsed)
violations = (silver.filter(F.col("violations").isNotNull())
    .select("inspection_id", "inspection_year", "results", "facility_type", "risk_category",
            F.explode(F.split("violations", r"\s+\|\s+")).alias("text"))
    .withColumn("violation_number", F.regexp_extract("text", r"^(\d+)\.", 1).cast("int"))
    .withColumn("violation_description", F.trim(F.regexp_extract("text", r"^\d+\.\s*(.*?)(\s+-\s+Comments:|$)", 1)))
    .withColumn("violation_comment", F.trim(F.regexp_extract("text", r"(?s)Comments:\s*(.*)$", 1)))
    .drop("text"))
violations.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(delta("silver_violations"))
violations = spark.read.format("delta").load(delta("silver_violations"))
ev["violations_rows"] = violations.count()
ev["violations_example"] = rows(violations.select("inspection_id", "violation_number", "violation_description",
                                                  F.substring("violation_comment", 1, 60).alias("comment")), 3)

# ====================================================================== GOLD
silver.createOrReplaceTempView("silver")
violations.createOrReplaceTempView("silver_violations")
outcomes = ", ".join(f"'{o}'" for o in OUTCOMES)

def outcome_table(group_column):
    return spark.sql(f"""
        SELECT {group_column},
               COUNT(*)                                                       AS inspections,
               SUM(CASE WHEN results = 'Pass' THEN 1 ELSE 0 END)                 AS pass,
               SUM(CASE WHEN results = 'Pass with Conditions' THEN 1 ELSE 0 END) AS pass_with_conditions,
               SUM(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END)                 AS fail,
               ROUND(100 * AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END), 2) AS fail_pct,
               ROUND(AVG(violation_count), 2)                                  AS avg_violations
        FROM silver
        WHERE results IN ({outcomes}) AND {group_column} IS NOT NULL
        GROUP BY {group_column}""")

gold = {
    "outcomes_by_year": outcome_table("inspection_year"),
    "outcomes_by_risk": outcome_table("risk_category"),
    "outcomes_by_facility": outcome_table("facility_type"),
    "outcomes_by_zip": outcome_table("zip"),
    "violation_summary": spark.sql(f"""
        SELECT violation_number, violation_description,
               COUNT(DISTINCT inspection_id)                                      AS inspections_cited,
               ROUND(100 * AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END), 2) AS fail_pct_when_cited
        FROM silver_violations
        WHERE results IN ({outcomes})
        GROUP BY violation_number, violation_description"""),
}
for name, table in gold.items():
    table.write.format("delta").mode("overwrite").save(delta("gold", name))
ev["gold"] = {name: spark.read.format("delta").load(delta("gold", name)).count() for name in gold}
log(f"Gold tables: {ev['gold']}")

# ====================================================================== Delta Lake operations
# Demo table: one year of Silver, loaded in steps so each operation is its own version.
demo = delta("demo", "inspections")
year = CFG["benchmark"]["analysis_year"]
one_year = silver.filter(F.col("inspection_year") == year).withColumn("month", F.month("inspection_date"))

# version 0: January-June
one_year.filter("month <= 6").drop("month").write.format("delta").save(demo)

# version 1: APPEND July-September
one_year.filter("month BETWEEN 7 AND 9").drop("month").write.format("delta").mode("append").save(demo)

# version 2: MERGE = 20 corrected existing records + October records (new)
corrected = (spark.read.format("delta").load(demo).orderBy("inspection_id").limit(20)
             .withColumn("inspection_type", F.concat(F.col("inspection_type"), F.lit(" (corrected)"))))
corrected_ids = [r.inspection_id for r in corrected.select("inspection_id").collect()]
updates = corrected.unionByName(one_year.filter("month = 10").drop("month"))

(DeltaTable.forPath(spark, demo).alias("t")
    .merge(updates.alias("s"), "t.inspection_id = s.inspection_id")
    .whenMatchedUpdateAll()          # existing inspection -> update it
    .whenNotMatchedInsertAll()       # new inspection      -> insert it
    .execute())
ev_ops = {"year": year, "merge_new_rows": one_year.filter("month = 10").count(), "merge_corrected_rows": 20}

# version 3: schema evolution - November-December arrive with a new column
new_data = one_year.filter("month >= 11").drop("month").withColumn("data_source", F.lit("city_portal_export"))
try:
    new_data.write.format("delta").mode("append").save(demo)          # rejected: schema mismatch
    ev_ops["without_mergeSchema"] = "accepted (unexpected)"
except Exception as e:
    ev_ops["without_mergeSchema"] = error_line(e)
ev_ops["schema_before"] = spark.read.format("delta").load(demo)._jdf.schema().treeString()
new_data.write.format("delta").mode("append").option("mergeSchema", "true").save(demo)
after = spark.read.format("delta").load(demo)
ev_ops["schema_after"] = after._jdf.schema().treeString()
ev_ops["data_source_counts"] = rows(after.groupBy("data_source").count())

rows_per_version = {v: spark.read.format("delta").option("versionAsOf", v).load(demo).count() for v in range(4)}
before_merge = (spark.read.format("delta").option("versionAsOf", 1).load(demo)
                .filter(F.col("inspection_id").isin(corrected_ids[:3])).select("inspection_id", "inspection_type"))
latest = (spark.read.format("delta").load(demo)
          .filter(F.col("inspection_id").isin(corrected_ids[:3])).select("inspection_id", "inspection_type"))
ev_ops["rows_per_version"] = rows_per_version
ev_ops["before_merge_v1"] = rows(before_merge.orderBy("inspection_id"))
ev_ops["latest"] = rows(latest.orderBy("inspection_id"))
ev_ops["history"] = history(demo)
ev["delta_ops"] = ev_ops
ev["history_bronze"] = history(delta("bronze"))
ev["history_silver"] = history(delta("silver"))

save_json("s2", ev)
log("Section 3 done")
spark.stop()
