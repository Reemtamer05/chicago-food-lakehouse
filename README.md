# Chicago Food Inspections: Spark Lakehouse Pipeline

CIE427 Big Data Engineering assignment. A PySpark and Delta Lake pipeline over the
[City of Chicago Food Inspections](https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5) dataset:

```
CSV -> Parquet (partitioned by year) -> Bronze Delta -> Silver Delta -> Gold Delta
```

## Structure

| Path | Contents |
|---|---|
| `config/config.yaml` | Paths, codecs, batch ranges and Spark settings |
| `src/common.py` | Spark session, CSV schema and shared utilities |
| `src/s0_download.py` | Dataset download |
| `src/s1_csv_to_parquet.py` | CSV to Parquet, codec and query comparison |
| `src/cleaning.py` | Silver cleaning and data-quality rules |
| `src/s2_lakehouse.py` | Bronze, Silver and Gold tables; Delta Lake operations |
| `src/s3_analysis.py` | KPIs and analysis |
| `src/s4_incremental.py` | Incremental batches and optimizations |

## Requirements

Java 17+, Python 3.10–3.13, and the packages in `requirements.txt` (PySpark 4.0.1, Delta Lake 4.0.0).

## Usage

```bash
pip install -r requirements.txt
python src/s0_download.py
./run_all.sh
```

Metrics, query plans and figures are written to `results/`. The dataset and generated Parquet and Delta
data are written to `data/`, which is not tracked.
