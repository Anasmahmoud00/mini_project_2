from dataclasses import dataclass
import os


@dataclass(frozen=True)
class ProjectConfig:
    spark_master: str
    hdfs_default_fs: str
    raw_trips_path: str
    zone_lookup_path: str
    curated_trips_path: str
    output_dir: str
    shuffle_partitions: str
    start_date: str
    end_date: str


def load_project_config() -> ProjectConfig:
    return ProjectConfig(
        spark_master=os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
        hdfs_default_fs=os.getenv("HDFS_DEFAULT_FS", "hdfs://namenode:9000"),
        raw_trips_path=os.getenv(
            "NYC_TAXI_RAW_TRIPS_PATH",
            "file:///tmp/project/spark_case_study/data/raw/*.csv",
        ),
        zone_lookup_path=os.getenv(
            "NYC_TAXI_ZONE_LOOKUP_PATH",
            "file:///tmp/project/spark_case_study/data/raw/taxi_zone_lookup.csv",
        ),
        curated_trips_path=os.getenv(
            "NYC_TAXI_CURATED_PARQUET_PATH",
            "hdfs://namenode:9000/user/student/spark_case_study/curated_taxi_parquet",
        ),
        output_dir=os.getenv(
            "SPARK_CASE_OUTPUT_DIR",
            "/tmp/project/spark_case_study/report_assets",
        ),
        shuffle_partitions=os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "200"),
        start_date=os.getenv("SPARK_CASE_START_DATE", "2015-01-01"),
        end_date=os.getenv("SPARK_CASE_END_DATE", "2015-12-31"),
    )

