"""Section 4: KPIs, outcome analysis, violation patterns and findings."""
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from common import PATH, delta, get_spark, log, rows, save_json  # noqa: E402

spark = get_spark("s3-analysis")
spark.read.format("delta").load(delta("silver")).createOrReplaceTempView("silver")
for name in ["outcomes_by_year", "outcomes_by_risk", "outcomes_by_facility", "outcomes_by_zip", "violation_summary"]:
    spark.read.format("delta").load(delta("gold", name)).createOrReplaceTempView(name)
ev = {}

# ====================================================================== KPIs
kpis = spark.sql("""
    WITH outcome AS (
        SELECT * FROM silver WHERE results IN ('Pass', 'Pass with Conditions', 'Fail')
    ),
    fails_per_business AS (
        SELECT license_no, COUNT(*) AS fails
        FROM outcome WHERE results = 'Fail' AND license_no > 0
        GROUP BY license_no
    )
    SELECT
        ROUND(100 * AVG(CASE WHEN results = 'Fail' THEN 1 ELSE 0 END), 2)                 AS fail_rate_pct,
        ROUND(100 * AVG(CASE WHEN results = 'Pass with Conditions' THEN 1 ELSE 0 END), 2) AS pass_with_conditions_pct,
        ROUND(AVG(violation_count), 2)                                                  AS avg_violations_per_inspection,
        ROUND(100 * AVG(CASE WHEN is_reinspection
                             THEN CASE WHEN results <> 'Fail' THEN 1 ELSE 0 END END), 2)   AS reinspection_pass_rate_pct,
        (SELECT ROUND(100 * AVG(CASE WHEN fails >= 2 THEN 1 ELSE 0 END), 2)
         FROM fails_per_business)                                                       AS repeat_failure_rate_pct
    FROM outcome
""")
kpis.write.format("delta").mode("overwrite").save(delta("gold", "kpis"))
k = kpis.collect()[0].asDict()
ev["kpis"] = [
    {"kpi": "Fail rate (%)", "value": k["fail_rate_pct"],
     "definition": "Fail / (Pass + Pass with Conditions + Fail)"},
    {"kpi": "Pass-with-conditions rate (%)", "value": k["pass_with_conditions_pct"],
     "definition": "Pass with Conditions / outcome inspections"},
    {"kpi": "Average violations per inspection", "value": k["avg_violations_per_inspection"],
     "definition": "Mean number of violations listed, outcome inspections"},
    {"kpi": "Re-inspection pass rate (%)", "value": k["reinspection_pass_rate_pct"],
     "definition": "Re-inspections ending Pass or Pass with Conditions / all re-inspections"},
    {"kpi": "Repeat-failure rate (%)", "value": k["repeat_failure_rate_pct"],
     "definition": "Businesses (license) that failed 2+ times / businesses that failed at least once"},
]
for x in ev["kpis"]:
    log(f"KPI {x['kpi']}: {x['value']}")

# ====================================================================== outcomes by time, risk, facility type, location
ev["by_year"] = rows(spark.sql("SELECT * FROM outcomes_by_year ORDER BY inspection_year"))
ev["by_risk"] = rows(spark.sql("SELECT * FROM outcomes_by_risk ORDER BY fail_pct DESC"))
ev["by_facility"] = rows(spark.sql("SELECT * FROM outcomes_by_facility ORDER BY inspections DESC LIMIT 10"))
ev["by_zip_highest"] = rows(spark.sql("""
    SELECT * FROM outcomes_by_zip WHERE inspections >= 500 ORDER BY fail_pct DESC LIMIT 10"""))
ev["by_zip_lowest"] = rows(spark.sql("""
    SELECT * FROM outcomes_by_zip WHERE inspections >= 500 ORDER BY fail_pct ASC LIMIT 5"""))

# ====================================================================== violations and failure patterns
ev["top_violations"] = rows(spark.sql("""
    SELECT violation_number, violation_description, inspections_cited, fail_pct_when_cited
    FROM violation_summary ORDER BY inspections_cited DESC LIMIT 10"""))
ev["violations_linked_to_fail"] = rows(spark.sql("""
    SELECT violation_number, violation_description, inspections_cited, fail_pct_when_cited
    FROM violation_summary WHERE inspections_cited >= 1000
    ORDER BY fail_pct_when_cited DESC LIMIT 10"""))
ev["violations_by_result"] = rows(spark.sql("""
    SELECT results, COUNT(*) AS inspections, ROUND(AVG(violation_count), 2) AS avg_violations
    FROM silver WHERE results IN ('Pass', 'Pass with Conditions', 'Fail')
    GROUP BY results ORDER BY avg_violations"""))

# ====================================================================== findings
fail_rate = k["fail_rate_pct"]
years = [r for r in ev["by_year"] if r["inspections"] >= 1000]
high = max(years, key=lambda r: r["fail_pct"])
low = min(years, key=lambda r: r["fail_pct"])
risk = {r["risk_category"]: r for r in ev["by_risk"]}
zip_hi, zip_lo = ev["by_zip_highest"][0], ev["by_zip_lowest"][0]
top_v = ev["violations_linked_to_fail"][0]
most = ev["top_violations"][0]
by_res = {r["results"]: r for r in ev["violations_by_result"]}
ev["findings"] = [
    f"Time: the fail rate was highest in {high['inspection_year']} ({high['fail_pct']}%) and lowest in "
    f"{low['inspection_year']} ({low['fail_pct']}%); the overall rate is {fail_rate}% (table by_year, Figure 1).",
    f"Risk: high-risk establishments fail {risk.get('High', {}).get('fail_pct')}% of inspections and low-risk "
    f"ones {risk.get('Low', {}).get('fail_pct')}% (table by_risk, Figure 2).",
    f"Location: among zip codes with 500+ inspections, {zip_hi['zip']} has the highest fail rate "
    f"({zip_hi['fail_pct']}%) and {zip_lo['zip']} the lowest ({zip_lo['fail_pct']}%).",
    f"Violations: failed inspections list {by_res.get('Fail', {}).get('avg_violations')} violations on average "
    f"vs {by_res.get('Pass', {}).get('avg_violations')} for passed ones; when violation #{top_v['violation_number']} "
    f"({top_v['violation_description'][:60]}) is cited, {top_v['fail_pct_when_cited']}% of inspections fail. "
    f"The most cited violation is #{most['violation_number']} ({most['violation_description'][:60]}), in "
    f"{most['inspections_cited']:,} inspections (Figure 3).",
]
for f in ev["findings"]:
    log(f)


# ====================================================================== charts
def bar(labels, values, title, xlabel, file):
    fig, ax = plt.subplots(figsize=(7, 0.4 * len(labels) + 1), dpi=150)
    ax.barh(labels[::-1], values[::-1], color="#257de0")
    for y, v in enumerate(values[::-1]):
        ax.text(v, y, f" {v:,}", va="center", fontsize=7)
    ax.set_title(title, loc="left")
    ax.set_xlabel(xlabel)
    ax.spines[["top", "right"]].set_visible(False)
    fig.tight_layout()
    fig.savefig(file)
    plt.close(fig)


fig_dir = f"{PATH['results']}/figures"
os.makedirs(fig_dir, exist_ok=True)

fig, ax = plt.subplots(figsize=(7, 3), dpi=150)
ax.plot([r["inspection_year"] for r in years], [r["fail_pct"] for r in years], marker="o", color="#257de0")
ax.set_ylim(bottom=0)
ax.set_title("Figure 1 - Fail rate by year (%)", loc="left")
ax.spines[["top", "right"]].set_visible(False)
fig.tight_layout()
fig.savefig(f"{fig_dir}/fig1_fail_rate_by_year.png")
plt.close(fig)

bar([r["risk_category"] for r in ev["by_risk"]], [r["fail_pct"] for r in ev["by_risk"]],
    "Figure 2 - Fail rate by risk category (%)", "Fail rate (%)", f"{fig_dir}/fig2_fail_rate_by_risk.png")
bar([f"#{r['violation_number']} {r['violation_description'][:40]}" for r in ev["top_violations"]],
    [r["inspections_cited"] for r in ev["top_violations"]],
    "Figure 3 - Most cited violations", "Inspections citing the violation", f"{fig_dir}/fig3_top_violations.png")

save_json("s3", ev)
log("Section 4 done")
spark.stop()
