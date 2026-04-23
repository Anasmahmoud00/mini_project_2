import argparse
import os
import sys
import tempfile
import zipfile

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.append(PROJECT_ROOT)

from common.config import load_project_config
from common.data_prep import load_curated_or_prepare, load_zone_lookup
from common.metrics import Timer, base_metric_record, capture_executor_memory
from common.output import ensure_output_directories, write_json, write_metrics_csv, write_text
from common.session import build_spark_session
from rdd.queries import get_rdd_query_specs


def _zip_project_for_pyfiles() -> str:
    temp_dir = tempfile.mkdtemp(prefix="spark_case_study_pyfiles_")
    zip_path = os.path.join(temp_dir, "spark_case_study_pyfiles.zip")
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for root, _, files in os.walk(PROJECT_ROOT):
            for filename in files:
                if not filename.endswith(".py"):
                    continue
                abs_path = os.path.join(root, filename)
                rel_path = os.path.relpath(abs_path, PROJECT_ROOT)
                archive.write(abs_path, rel_path)
    return zip_path


def parse_args():
    parser = argparse.ArgumentParser(description="Run the 10 RDD queries for the Spark case study.")
    parser.add_argument("--curated-path", default=None, help="Curated parquet path.")
    parser.add_argument("--zone-lookup-path", default=None, help="Taxi zone lookup CSV path.")
    parser.add_argument("--output-dir", default=None, help="Output directory for plans/metrics/previews.")
    parser.add_argument("--start-date", default=None, help="Start date for partition-pruning query (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=None, help="End date for partition-pruning query (YYYY-MM-DD).")
    parser.add_argument("--preview-rows", default=20, type=int, help="Number of preview rows to save.")
    return parser.parse_args()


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

    spark = build_spark_session("Spark Case Study - RDD API", cfg)
    metrics_rows = []
    try:
        pyfiles_zip = _zip_project_for_pyfiles()
        spark.sparkContext.addPyFile(pyfiles_zip)

        trips_df = load_curated_or_prepare(spark, cfg)
        zones_df = load_zone_lookup(spark, cfg.zone_lookup_path)

        trips_rdd = (
            trips_df.select(
                "pickup_date",
                "pickup_hour",
                "PULocationID",
                "DOLocationID",
                "trip_distance",
                "fare_amount",
                "tip_amount",
                "total_amount",
                "payment_type",
                "trip_duration_min",
            )
            .rdd.map(lambda r: r.asDict(recursive=True))
            .persist()
        )
        zones_rdd = zones_df.select("LocationID", "Borough", "Zone").rdd.map(
            lambda r: r.asDict(recursive=True)
        )
        zone_map = {
            int(item["LocationID"]): {
                "Borough": item["Borough"],
                "Zone": item["Zone"],
            }
            for item in zones_rdd.collect()
        }
        zone_broadcast = spark.sparkContext.broadcast(zone_map)

        print("=" * 90)
        print("RUNNING RDD QUERY SUITE")
        print("=" * 90)
        print(f"Curated dataset path: {cfg.curated_trips_path}")
        print(f"Zone lookup path: {cfg.zone_lookup_path}")
        print(f"Output directory: {cfg.output_dir}")
        print(f"Date range (Q10): {start_date} to {end_date}")

        for spec in get_rdd_query_specs():
            print(f"\n[{spec.query_id}] {spec.title}")
            timer = Timer.start()
            outcome = spec.run_query(
                trips_rdd=trips_rdd,
                zones_rdd=zones_rdd,
                zone_broadcast=zone_broadcast,
                start_date=start_date,
                end_date=end_date,
                preview_rows=args.preview_rows,
            )
            elapsed_ms = timer.elapsed_ms()
            memory_metrics = capture_executor_memory(spark.sparkContext)

            write_text(
                os.path.join(output_dirs["plans_rdd"], f"{spec.query_id.lower()}_lineage.txt"),
                outcome.lineage,
            )
            write_json(
                os.path.join(output_dirs["preview_rdd"], f"{spec.query_id.lower()}_preview.json"),
                outcome.preview,
            )

            metric_row = base_metric_record(spec.query_id, spec.title, "RDD")
            metric_row.update(
                {
                    "duration_ms": round(elapsed_ms, 2),
                    "row_count": outcome.row_count,
                    # RDD API does not expose SQL-stage shuffle metrics directly in a simple API.
                    "shuffle_read_bytes": 0,
                    "shuffle_write_bytes": 0,
                    **memory_metrics,
                }
            )
            metrics_rows.append(metric_row)

            print(
                f"  rows={outcome.row_count}, time_ms={metric_row['duration_ms']}, "
                f"shuffle_read={metric_row['shuffle_read_bytes']}, "
                f"shuffle_write={metric_row['shuffle_write_bytes']}"
            )

        write_json(os.path.join(output_dirs["metrics"], "rdd_metrics.json"), metrics_rows)
        write_metrics_csv(os.path.join(output_dirs["metrics"], "rdd_metrics.csv"), metrics_rows)
        print("\nRDD queries completed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
