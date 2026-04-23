from __future__ import annotations

from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    hour,
    lit,
    to_date,
    to_timestamp,
    unix_timestamp,
    when,
)

from common.config import ProjectConfig
from common.schema import raw_trip_schema, zone_lookup_schema


def _pick_column(df: DataFrame, candidates) -> Optional[str]:
    names = set(df.columns)
    for candidate in candidates:
        if candidate in names:
            return candidate
    return None


def spark_path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(filesystem.exists(hadoop_path))


def _read_raw_trips(
    spark: SparkSession,
    path: str,
    input_format: Optional[str] = None,
) -> DataFrame:
    fmt = input_format
    if not fmt:
        lower = path.lower()
        if lower.endswith(".parquet"):
            fmt = "parquet"
        elif lower.endswith(".json"):
            fmt = "json"
        else:
            fmt = "csv"

    if fmt == "parquet":
        return spark.read.parquet(path)
    if fmt == "json":
        return spark.read.json(path)
    if fmt == "csv":
        return (
            spark.read.option("header", True)
            .schema(raw_trip_schema())
            .csv(path)
        )
    raise ValueError("Unsupported input format: {}".format(fmt))


def standardize_trip_columns(raw_df: DataFrame) -> DataFrame:
    pickup_col = _pick_column(
        raw_df,
        ["pickup_datetime", "tpep_pickup_datetime", "lpep_pickup_datetime"],
    )
    dropoff_col = _pick_column(
        raw_df,
        ["dropoff_datetime", "tpep_dropoff_datetime", "lpep_dropoff_datetime"],
    )
    pu_col = _pick_column(raw_df, ["PULocationID", "pu_location_id", "pickup_location_id"])
    do_col = _pick_column(raw_df, ["DOLocationID", "do_location_id", "dropoff_location_id"])
    payment_col = _pick_column(raw_df, ["payment_type"])
    passenger_col = _pick_column(raw_df, ["passenger_count"])
    distance_col = _pick_column(raw_df, ["trip_distance"])
    fare_col = _pick_column(raw_df, ["fare_amount"])
    tip_col = _pick_column(raw_df, ["tip_amount"])
    total_col = _pick_column(raw_df, ["total_amount"])

    required_mapping = {
        "pickup_datetime": pickup_col,
        "dropoff_datetime": dropoff_col,
        "PULocationID": pu_col,
        "DOLocationID": do_col,
        "trip_distance": distance_col,
        "fare_amount": fare_col,
        "tip_amount": tip_col,
        "total_amount": total_col,
    }
    missing = [alias for alias, source in required_mapping.items() if source is None]
    if missing:
        raise ValueError("Missing required columns for NYC taxi processing: {}".format(missing))

    passenger_expr = col(passenger_col).cast("double") if passenger_col else lit(1.0)
    payment_expr = col(payment_col).cast("string") if payment_col else lit("unknown")

    standardized = raw_df.select(
        to_timestamp(col(pickup_col)).alias("pickup_datetime"),
        to_timestamp(col(dropoff_col)).alias("dropoff_datetime"),
        col(pu_col).cast("int").alias("PULocationID"),
        col(do_col).cast("int").alias("DOLocationID"),
        passenger_expr.alias("passenger_count"),
        col(distance_col).cast("double").alias("trip_distance"),
        payment_expr.alias("payment_type"),
        col(fare_col).cast("double").alias("fare_amount"),
        col(tip_col).cast("double").alias("tip_amount"),
        col(total_col).cast("double").alias("total_amount"),
    )
    return standardized


def enrich_and_clean_trips(trips_df: DataFrame) -> DataFrame:
    enriched = (
        trips_df.withColumn("pickup_date", to_date(col("pickup_datetime")))
        .withColumn("pickup_hour", hour(col("pickup_datetime")))
        .withColumn(
            "trip_duration_min",
            (
                unix_timestamp(col("dropoff_datetime"))
                - unix_timestamp(col("pickup_datetime"))
            )
            / lit(60.0),
        )
        .withColumn(
            "fare_per_mile",
            when(col("trip_distance") > 0, col("total_amount") / col("trip_distance")),
        )
        .withColumn(
            "tip_rate",
            when(col("fare_amount") > 0, col("tip_amount") / col("fare_amount")),
        )
        .withColumn("passenger_count", coalesce(col("passenger_count"), lit(1.0)))
        .withColumn("payment_type", coalesce(col("payment_type"), lit("unknown")))
    )

    return (
        enriched.filter(col("pickup_datetime").isNotNull())
        .filter(col("dropoff_datetime").isNotNull())
        .filter(col("pickup_date").isNotNull())
        .filter(col("trip_distance") > 0)
        .filter(col("fare_amount") >= 0)
        .filter(col("tip_amount") >= 0)
        .filter(col("total_amount") >= 0)
        .filter((col("trip_duration_min") > 0) & (col("trip_duration_min") <= 720))
        .filter(col("PULocationID").isNotNull())
        .filter(col("DOLocationID").isNotNull())
    )


def prepare_taxi_dataframe_from_raw(
    spark: SparkSession,
    raw_path: str,
    input_format: Optional[str] = None,
) -> DataFrame:
    raw = _read_raw_trips(spark=spark, path=raw_path, input_format=input_format)
    standardized = standardize_trip_columns(raw)
    return enrich_and_clean_trips(standardized)


def prepare_and_write_curated_dataset(
    spark: SparkSession,
    raw_path: str,
    curated_path: str,
    input_format: Optional[str] = None,
) -> DataFrame:
    curated = prepare_taxi_dataframe_from_raw(
        spark=spark,
        raw_path=raw_path,
        input_format=input_format,
    )
    curated.write.mode("overwrite").partitionBy("pickup_date").parquet(curated_path)
    return curated


def load_curated_or_prepare(spark: SparkSession, cfg: ProjectConfig) -> DataFrame:
    if spark_path_exists(spark, cfg.curated_trips_path):
        return spark.read.parquet(cfg.curated_trips_path)

    if not spark_path_exists(spark, cfg.raw_trips_path):
        raise FileNotFoundError(
            "Curated dataset not found and raw NYC taxi file is missing. "
            "Checked curated path: {}, raw path: {}".format(cfg.curated_trips_path, cfg.raw_trips_path)
        )

    return prepare_and_write_curated_dataset(
        spark=spark,
        raw_path=cfg.raw_trips_path,
        curated_path=cfg.curated_trips_path,
    )


def load_zone_lookup(spark: SparkSession, zone_path: str) -> DataFrame:
    zone_df = (
        spark.read.option("header", True)
        .schema(zone_lookup_schema())
        .csv(zone_path)
        .select(
            col("LocationID").cast("int").alias("LocationID"),
            coalesce(col("Borough"), lit("Unknown")).alias("Borough"),
            coalesce(col("Zone"), lit("Unknown")).alias("Zone"),
            coalesce(col("service_zone"), lit("Unknown")).alias("service_zone"),
        )
    )
    return zone_df.filter(col("LocationID").isNotNull())

