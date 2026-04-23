# Spark Case Study - NYC Taxi Trips

This folder implements **Mini Project 2 (Spark Case Study)** with:

- 10 required queries
- Each query in 3 APIs: `RDD`, `DataFrame`, `Spark SQL`
- Execution plan capture (`.explain(True)` equivalent via query execution strings)
- Performance/metrics export (runtime, shuffle bytes when available, memory snapshot)
- Scalability experiments (partitions, resource profile, caching, CSV vs Parquet)

## Project Structure

```text
spark_case_study/
|-- common/
|   |-- config.py
|   |-- session.py
|   |-- schema.py
|   |-- data_prep.py
|   |-- metrics.py
|   `-- output.py
|-- dataframe/
|   |-- queries.py
|   `-- run_dataframe_queries.py
|-- sql/
|   |-- query_texts.py
|   `-- run_sql_queries.py
|-- rdd/
|   |-- queries.py
|   `-- run_rdd_queries.py
|-- scalability/
|   |-- run_scalability_experiments.py
|   `-- run_scalability.bat
|-- report_assets/
|   `-- .gitkeep
`-- prepare_dataset.py
```

## Dataset Expectations

- Primary dataset: NYC TLC trips (CSV/JSON/Parquet)
- Size target: >= 1,000,000 rows
- Columns used:
  - `pickup/dropoff datetime`
  - `PULocationID`, `DOLocationID`
  - `trip_distance`, `fare_amount`, `tip_amount`, `total_amount`
  - `passenger_count`, `payment_type`
- Zone lookup CSV:
  - `LocationID`, `Borough`, `Zone`, `service_zone`

## Environment Variables (Optional)

Defaults are already set in `common/config.py`.

```bash
SPARK_MASTER_URL=spark://spark-master:7077
HDFS_DEFAULT_FS=hdfs://namenode:9000
NYC_TAXI_RAW_TRIPS_PATH=file:///tmp/spark-data/nyc_taxi_trips.csv
NYC_TAXI_ZONE_LOOKUP_PATH=file:///tmp/spark-data/taxi_zone_lookup.csv
NYC_TAXI_CURATED_PARQUET_PATH=hdfs://namenode:9000/user/student/spark_case_study/curated_taxi_parquet
SPARK_CASE_OUTPUT_DIR=file:///tmp/spark-data/spark_case_study/report_assets
SPARK_SQL_SHUFFLE_PARTITIONS=200
SPARK_CASE_START_DATE=2024-01-01
SPARK_CASE_END_DATE=2024-01-07
```

## Running the Project

## 1) Copy project to Spark container

```bash
docker cp spark_case_study spark-master:/opt/
```

## 2) Prepare curated Parquet dataset

```bash
docker exec spark-master bash -c "spark-submit --master spark://spark-master:7077 /opt/spark_case_study/prepare_dataset.py"
```

## 3) Run DataFrame queries (Q1-Q10)

```bash
docker exec spark-master bash -c "spark-submit --master spark://spark-master:7077 /opt/spark_case_study/dataframe/run_dataframe_queries.py"
```

## 4) Run SQL queries (Q1-Q10)

```bash
docker exec spark-master bash -c "spark-submit --master spark://spark-master:7077 /opt/spark_case_study/sql/run_sql_queries.py"
```

## 5) Run RDD queries (Q1-Q10)

```bash
docker exec spark-master bash -c "spark-submit --master spark://spark-master:7077 /opt/spark_case_study/rdd/run_rdd_queries.py"
```

## 6) Run scalability experiments

```bash
docker exec spark-master bash -c "spark-submit --master spark://spark-master:7077 /opt/spark_case_study/scalability/run_scalability_experiments.py"
```

## Output Artifacts (for report)

Outputs are written under `SPARK_CASE_OUTPUT_DIR`:

- `plans/dataframe/q*_plan.txt`
- `plans/sql/q*_plan.txt`
- `plans/rdd/q*_lineage.txt`
- `previews/dataframe/q*_preview.json`
- `previews/sql/q*_preview.json`
- `previews/rdd/q*_preview.json`
- `metrics/dataframe_metrics.csv|json`
- `metrics/sql_metrics.csv|json`
- `metrics/rdd_metrics.csv|json`
- `metrics/scalability_metrics.csv|json`

## Query Coverage

1. Complex filtering
2. Aggregations (`SUM/AVG/COUNT/MAX/MIN`)
3. Grouping by multiple attributes
4. Sorting and ranking
5. Window moving average
6. Window cumulative sum
7. Nested subquery
8. Broadcast join optimization
9. Sort-merge join optimization
10. Partition pruning and caching

## Notes For Report Writing

- Use `plans/*` files for logical/optimized/physical plan discussion.
- Use `metrics/*.csv` for comparison tables.
- For RDD plan comparison, reference `q*_lineage.txt` (`toDebugString`).
- Capture Spark UI screenshots (jobs/stages/sql/executors) for shuffle and memory evidence.

