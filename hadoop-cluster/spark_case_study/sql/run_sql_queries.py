import argparse
import os
import sys
from typing import Dict

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.append(PROJECT_ROOT)

from common.config import load_project_config
from common.data_prep import load_curated_or_prepare, load_zone_lookup
from common.metrics import (
    Timer,
    base_metric_record,
    capture_executor_memory,
    extract_sql_metrics,
    query_execution_string,
)
from common.output import ensure_output_directories, write_json, write_metrics_csv, write_text
from common.session import build_spark_session
from sql.query_texts import get_sql_query_specs


def parse_args():
    parser = argparse.ArgumentParser(description="Run the 10 Spark SQL queries for the case study.")
    parser.add_argument("--curated-path", default=None, help="Curated parquet path.")
    parser.add_argument("--zone-lookup-path", default=None, help="Taxi zone lookup CSV path.")
    parser.add_argument("--output-dir", default=None, help="Output directory for plans/metrics/previews.")
    parser.add_argument("--start-date", default=None, help="Start date for partition-pruning query (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=None, help="End date for partition-pruning query (YYYY-MM-DD).")
    parser.add_argument("--preview-rows", default=20, type=int, help="Number of preview rows to save.")
    return parser.parse_args()


def _apply_conf_overrides(spark, overrides: Dict[str, str]) -> Dict[str, str]:
    previous = {}
    for key, value in overrides.items():
        previous[key] = spark.conf.get(key, None)
        spark.conf.set(key, value)
    return previous


def _restore_conf_overrides(spark, previous: Dict[str, str]) -> None:
    for key, value in previous.items():
        if value is None:
            try:
                spark.conf.unset(key)
            except Exception:
                # Some Spark distributions do not support unsetting certain keys at runtime.
                pass
        else:
            spark.conf.set(key, value)


def main():
    args = parse_args()
    cfg = load_project_config()
    if args.curated_path:
        cfg = cfg.__class__(**{**cfg.__dict__, "curated_trips_path": args.curated_path})
    if args.zone_lookup_path:
        cfg = cfg.__class__(**{**cfg.__dict__, "zone_lookup_path": args.zone_lookup_path})
    if args.output_dir:
        cfg = cfg.__class__(**{**cfg.__dict__, "output_dir": args.output_dir})

    start_date = args.start_date or cfg.start_date
    end_date = args.end_date or cfg.end_date
    output_dirs = ensure_output_directories(cfg.output_dir)

    spark = build_spark_session("Spark Case Study - SQL API", cfg)
    metrics_rows = []
    try:
        trips_df = load_curated_or_prepare(spark, cfg).persist()
        zones_df = load_zone_lookup(spark, cfg.zone_lookup_path).persist()
        trips_df.createOrReplaceTempView("trips")
        zones_df.createOrReplaceTempView("zones")

        print("=" * 90)
        print("RUNNING SPARK SQL QUERY SUITE")
        print("=" * 90)
        print(f"Curated dataset path: {cfg.curated_trips_path}")
        print(f"Zone lookup path: {cfg.zone_lookup_path}")
        print(f"Output directory: {cfg.output_dir}")
        print(f"Date range (Q10): {start_date} to {end_date}")

        query_specs = get_sql_query_specs(start_date=start_date, end_date=end_date)
        for spec in query_specs:
            print(f"\n[{spec.query_id}] {spec.title}")
            previous_conf = _apply_conf_overrides(spark, spec.conf_overrides)
            try:
                for statement in spec.setup_statements:
                    spark.sql(statement)

                timer = Timer.start()
                result_df = spark.sql(spec.sql)
                row_count = result_df.count()
                preview_rows = [row.asDict(recursive=True) for row in result_df.limit(args.preview_rows).collect()]
                elapsed_ms = timer.elapsed_ms()

                sql_metrics = extract_sql_metrics(result_df)
                memory_metrics = capture_executor_memory(spark.sparkContext)
                explain_text = query_execution_string(result_df)

                write_text(
                    os.path.join(output_dirs["plans_sql"], f"{spec.query_id.lower()}_plan.txt"),
                    explain_text,
                )
                write_json(
                    os.path.join(output_dirs["preview_sql"], f"{spec.query_id.lower()}_preview.json"),
                    preview_rows,
                )

                metric_row = base_metric_record(spec.query_id, spec.title, "SQL")
                metric_row.update(
                    {
                        "duration_ms": round(elapsed_ms, 2),
                        "row_count": row_count,
                        "shuffle_read_bytes": sql_metrics["shuffle_read_bytes"],
                        "shuffle_write_bytes": sql_metrics["shuffle_write_bytes"],
                        **memory_metrics,
                    }
                )
                metrics_rows.append(metric_row)

                print(
                    f"  rows={row_count}, time_ms={metric_row['duration_ms']}, "
                    f"shuffle_read={metric_row['shuffle_read_bytes']}, "
                    f"shuffle_write={metric_row['shuffle_write_bytes']}"
                )
            finally:
                for statement in spec.cleanup_statements:
                    spark.sql(statement)
                _restore_conf_overrides(spark, previous_conf)

        write_json(os.path.join(output_dirs["metrics"], "sql_metrics.json"), metrics_rows)
        write_metrics_csv(os.path.join(output_dirs["metrics"], "sql_metrics.csv"), metrics_rows)
        print("\nSQL queries completed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
