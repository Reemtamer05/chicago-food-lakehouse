"""Silver-layer cleaning and data-quality rules."""
from pyspark.sql import functions as F

OUTCOMES = ["Pass", "Pass with Conditions", "Fail"]
ALL_RESULTS = OUTCOMES + ["Out of Business", "No Entry", "Not Ready", "Business Not Located"]

TEXT_COLUMNS = ["dba_name", "aka_name", "facility_type", "risk", "address", "city", "state", "zip",
                "inspection_type", "results", "violations"]

SILVER_COLUMNS = ["inspection_id", "license_no", "dba_name", "aka_name", "facility_type", "risk",
                  "risk_level", "risk_category", "address", "city", "state", "zip", "latitude", "longitude",
                  "inspection_date", "inspection_year", "inspection_type", "is_reinspection", "results",
                  "violations", "violation_count", "ingested_at"]


def clean(df):
    # 1. empty or blank text -> NULL, and remove extra spaces
    for c in TEXT_COLUMNS:
        df = df.withColumn(c, F.when(F.trim(c) != "", F.trim(c)))

    in_chicago = F.col("latitude").between(41.6, 42.1) & F.col("longitude").between(-88.0, -87.5)
    df = (df
        # 2. consistent spelling
        .withColumn("dba_name", F.upper("dba_name"))
        .withColumn("aka_name", F.upper("aka_name"))
        .withColumn("city", F.upper("city"))
        .withColumn("state", F.upper("state"))
        .withColumn("facility_type", F.initcap("facility_type"))          # 'restaurant' -> 'Restaurant'
        .withColumn("results", F.when(F.col("results") == "Pass w/ Conditions", "Pass with Conditions")
                                .otherwise(F.col("results")))
        # 3. data types: 'Risk 1 (High)' -> risk_level 1 + risk_category 'High'; zip -> 5 digits
        .withColumn("risk_level", F.regexp_extract("risk", r"Risk (\d)", 1).cast("int"))
        .withColumn("risk_category", F.when(F.col("risk_level") == 1, "High")
                                      .when(F.col("risk_level") == 2, "Medium")
                                      .when(F.col("risk_level") == 3, "Low")
                                      .when(F.col("risk") == "All", "All"))
        .withColumn("zip", F.regexp_extract("zip", r"(\d{5})", 1))
        .withColumn("zip", F.when(F.col("zip") != "", F.col("zip")))
        # 4. impossible coordinates (outside Chicago) -> NULL
        .withColumn("latitude", F.when(in_chicago, F.col("latitude")))
        .withColumn("longitude", F.when(F.col("latitude").isNotNull(), F.col("longitude")))
        # 5. derived columns
        .withColumn("is_reinspection", F.coalesce(F.lower("inspection_type").contains("re-inspection"), F.lit(False)))
        .withColumn("violation_count", F.when(F.col("violations").isNull(), 0)
                                        .otherwise(F.size(F.split("violations", r"\s+\|\s+"))))
    )
    # 6. missing categories -> 'Unknown'
    return df.fillna({"facility_type": "Unknown", "risk_category": "Unknown"})


# Critical rules: a matching record is invalid and goes to the quarantine table.
CRITICAL_RULES = {
    "malformed_csv_row": "corrupt_record IS NOT NULL",
    "missing_inspection_id": "inspection_id IS NULL",
    "missing_or_invalid_date": "inspection_date IS NULL OR inspection_date < DATE'2010-01-01' "
                               "OR inspection_date > current_date()",
    "unknown_result": "results IS NULL OR results NOT IN ({})".format(", ".join(f"'{r}'" for r in ALL_RESULTS)),
    "missing_business_name": "dba_name IS NULL",
}
# Warning rules: the record stays in Silver and is counted in dq_results.
WARNING_RULES = {
    "fail_without_listed_violations": "results = 'Fail' AND violation_count = 0",
    "missing_zip": "zip IS NULL",
    "missing_or_bad_coordinates": "latitude IS NULL",
}


def split_valid_invalid(df):
    """Adds the list of broken critical rules; returns (valid rows, invalid rows)."""
    broken = [F.when(F.expr(condition), F.lit(name)) for name, condition in CRITICAL_RULES.items()]
    df = df.withColumn("dq_failed_rules", F.concat_ws(",", *broken))     # '' when nothing is broken
    valid = df.filter("dq_failed_rules = ''").drop("dq_failed_rules")
    invalid = df.filter("dq_failed_rules <> ''")
    return valid, invalid


def to_silver(df):
    """clean -> drop invalid -> one row per inspection_id."""
    valid, invalid = split_valid_invalid(clean(df))
    return valid.dropDuplicates(["inspection_id"]).select(SILVER_COLUMNS), invalid
