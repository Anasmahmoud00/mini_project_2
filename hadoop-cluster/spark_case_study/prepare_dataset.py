import argparse
import os
import sys

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
if CURRENT_DIR not in sys.path:
    sys.path.append(CURRENT_DIR)

from common.config import load_project_config
from common.data_prep import load_zone_lookup, prepare_and_write_curated_dataset
from common.session import build_spark_session


def parse_args():
    parser = argparse.ArgumentParser(
        description="Prepare NYC taxi dataset and write curated Parquet output."
    )
    parser.add_argument("--raw-trips-path", default=None, help="Raw trips input path.")
    parser.add_argument("--zone-lookup-path", default=None, help="Zone lookup CSV path.")
    parser.add_argument("--curated-path", default=None, help="Output curated parquet path.")
    return parser.parse_args()


def main():
    args = parse_args()
    cfg = load_project_config()
    raw_trips_path = args.raw_trips_path or cfg.raw_trips_path
    zone_lookup_path = args.zone_lookup_path or cfg.zone_lookup_path
    curated_path = args.curated_path or cfg.curated_trips_path

    spark = build_spark_session("NYC Taxi Data Preparation", cfg)
    try:
        print("=" * 80)
        print("NYC TAXI DATA PREPARATION")
        print("=" * 80)
        print("Raw trips path: {}".format(raw_trips_path))
        print("Zone lookup path: {}".format(zone_lookup_path))
        print("Curated output path: {}".format(curated_path))

        curated_df = prepare_and_write_curated_dataset(
            spark=spark,
            raw_path=raw_trips_path,
            curated_path=curated_path,
        )
        zone_df = load_zone_lookup(spark, zone_lookup_path)

        print("\nCurated row count:", curated_df.count())
        print("Curated schema:")
        curated_df.printSchema()
        print("\nZone lookup row count:", zone_df.count())
        print("Zone lookup schema:")
        zone_df.printSchema()

        print("\nSample curated records:")
        curated_df.show(5, truncate=False)
        print("\nSample zone records:")
        zone_df.show(5, truncate=False)
        print("\nData preparation completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

