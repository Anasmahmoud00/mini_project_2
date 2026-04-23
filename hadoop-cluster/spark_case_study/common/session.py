from typing import Dict, Optional

from pyspark.sql import SparkSession

from common.config import ProjectConfig


def build_spark_session(
    app_name: str,
    cfg: ProjectConfig,
    extra_conf: Optional[Dict[str, str]] = None,
) -> SparkSession:
    conf = {
        "spark.hadoop.fs.defaultFS": cfg.hdfs_default_fs,
        "spark.sql.shuffle.partitions": cfg.shuffle_partitions,
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
    }
    if extra_conf:
        conf.update(extra_conf)

    builder = SparkSession.builder.appName(app_name).master(cfg.spark_master)
    for key, value in conf.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

