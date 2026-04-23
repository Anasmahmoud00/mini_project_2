import argparse
import os
import sys
from typing import Dict, List

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.append(PROJECT_ROOT)

from pyspark.sql.functions import avg, col, count, sum as spark_sum

from common.config import load_project_config
from common.data_prep import (
    load_curated_or_prepare,
    prepare_taxi_dataframe_from_raw,
)
from common.metrics import Timer
from common.output import ensure_output_directories, write_json, write_metrics_csv
from common.session import build_spark_session


def parse_args():
    parser = argparse.ArgumentParser(description="Run scalability and optimization experiments.")
    parser.add_argument("--output-dir", default=None, help="Output directory for metrics.")
    parser.add_argument("--start-date", default=None, help="Start date for cache experiment (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=None, help="End date for cache experiment (YYYY-MM-DD).")
    return parser.parse_args()


def _new_cfg(cfg, overrides: Dict[str, str]):
    payload = dict(cfg.__dict__)
    payload.update(overrides)
    return cfg.__class__(**payload)


def _benchmark_revenue_query(df) -> int:
    return (
        df.groupBy("pickup_date")
        .agg(
            count("*").alias("trip_count"),
            spark_sum("total_amount").alias("total_revenue"),
            avg("trip_duration_min").alias("avg_duration_min"),
        )
        .count()
    )


def _run_with_session(cfg, app_name: str, extra_conf: Dict[str, str], run_fn):
    spark = build_spark_session(app_name=app_name, cfg=cfg, extra_conf=extra_conf)
    try:
        return run_fn(spark)
    finally:
        spark.stop()


def run_partition_experiment(cfg) -> List[Dict]:
    rows = []
    partition_values = ["50", "100", "200"]
    for partitions in partition_values:
        def _job(spark):
            trips = load_curated_or_prepare(spark, cfg)
            timer = Timer.start()
            row_count = _benchmark_revenue_query(trips)
            return {"duration_ms": round(timer.elapsed_ms(), 2), "row_count": row_count}

        result = _run_with_session(
            cfg=cfg,
            app_name=f"Scalability partitions={partitions}",
            extra_conf={"spark.sql.shuffle.partitions": partitions},
            run_fn=_job,
        )
        rows.append(
            {
                "experiment": "shuffle_partitions",
                "setting": partitions,
                **result,
            }
        )
    return rows


def run_cluster_profile_experiment(cfg) -> List[Dict]:
    rows = []
    profiles = [
        {"label": "cores_max_2", "conf": {"spark.cores.max": "2"}},
        {"label": "cores_max_4", "conf": {"spark.cores.max": "4"}},
    ]
    for profile in profiles:
        def _job(spark):
            trips = load_curated_or_prepare(spark, cfg)
            timer = Timer.start()
            row_count = _benchmark_revenue_query(trips)
            return {"duration_ms": round(timer.elapsed_ms(), 2), "row_count": row_count}

        result = _run_with_session(
            cfg=cfg,
            app_name=f"Scalability profile={profile['label']}",
            extra_conf=profile["conf"],
            run_fn=_job,
        )
        rows.append(
            {
                "experiment": "cluster_profile",
                "setting": profile["label"],
                **result,
            }
        )
    return rows


def run_cache_experiment(cfg, start_date: str, end_date: str) -> List[Dict]:
    rows = []

    def _job(spark):
        trips = load_curated_or_prepare(spark, cfg)
        filtered = trips.filter(
            (col("pickup_date") >= start_date) & (col("pickup_date") <= end_date)
        )

        uncached_timer = Timer.start()
        uncached_count = _benchmark_revenue_query(filtered)
        uncached_duration = round(uncached_timer.elapsed_ms(), 2)

        cached = filtered.cache()
        cached.count()
        cached_timer = Timer.start()
        cached_count = _benchmark_revenue_query(cached)
        cached_duration = round(cached_timer.elapsed_ms(), 2)
        cached.unpersist()

        return {
            "uncached_duration_ms": uncached_duration,
            "cached_duration_ms": cached_duration,
            "uncached_row_count": uncached_count,
            "cached_row_count": cached_count,
        }

    result = _run_with_session(
        cfg=cfg,
        app_name="Scalability cache impact",
        extra_conf={},
        run_fn=_job,
    )
    rows.append(
        {
            "experiment": "cache_impact",
            "setting": f"{start_date}_to_{end_date}",
            "duration_ms": result["uncached_duration_ms"],
            "row_count": result["uncached_row_count"],
            "variant": "uncached",
        }
    )
    rows.append(
        {
            "experiment": "cache_impact",
            "setting": f"{start_date}_to_{end_date}",
            "duration_ms": result["cached_duration_ms"],
            "row_count": result["cached_row_count"],
            "variant": "cached",
        }
    )
    return rows


def run_format_experiment(cfg) -> List[Dict]:
    rows = []

    def _job(spark):
        curated = load_curated_or_prepare(spark, cfg)
        timer_parquet = Timer.start()
        parquet_count = _benchmark_revenue_query(curated)
        parquet_duration = round(timer_parquet.elapsed_ms(), 2)

        csv_ready = prepare_taxi_dataframe_from_raw(spark, cfg.raw_trips_path, input_format="csv")
        timer_csv = Timer.start()
        csv_count = _benchmark_revenue_query(csv_ready)
        csv_duration = round(timer_csv.elapsed_ms(), 2)

        return {
            "parquet_duration_ms": parquet_duration,
            "parquet_row_count": parquet_count,
            "csv_duration_ms": csv_duration,
            "csv_row_count": csv_count,
        }

    result = _run_with_session(
        cfg=cfg,
        app_name="Scalability format comparison",
        extra_conf={},
        run_fn=_job,
    )
    rows.append(
        {
            "experiment": "format_comparison",
            "setting": "parquet",
            "duration_ms": result["parquet_duration_ms"],
            "row_count": result["parquet_row_count"],
        }
    )
    rows.append(
        {
            "experiment": "format_comparison",
            "setting": "csv",
            "duration_ms": result["csv_duration_ms"],
            "row_count": result["csv_row_count"],
        }
    )
    return rows


def main():
    args = parse_args()
    cfg = load_project_config()
    if args.output_dir:
        cfg = _new_cfg(cfg, {"output_dir": args.output_dir})

    output_dirs = ensure_output_directories(cfg.output_dir)
    start_date = args.start_date or cfg.start_date
    end_date = args.end_date or cfg.end_date

    all_rows: List[Dict] = []
    all_rows.extend(run_partition_experiment(cfg))
    all_rows.extend(run_cluster_profile_experiment(cfg))
    all_rows.extend(run_cache_experiment(cfg, start_date=start_date, end_date=end_date))
    all_rows.extend(run_format_experiment(cfg))

    write_json(
        os.path.join(output_dirs["metrics"], "scalability_metrics.json"),
        all_rows,
    )
    write_metrics_csv(
        os.path.join(output_dirs["metrics"], "scalability_metrics.csv"),
        all_rows,
    )

    print("=" * 90)
    print("SCALABILITY EXPERIMENTS COMPLETED")
    print("=" * 90)
    print(f"Metrics JSON: {os.path.join(output_dirs['metrics'], 'scalability_metrics.json')}")
    print(f"Metrics CSV : {os.path.join(output_dirs['metrics'], 'scalability_metrics.csv')}")


if __name__ == "__main__":
    main()
