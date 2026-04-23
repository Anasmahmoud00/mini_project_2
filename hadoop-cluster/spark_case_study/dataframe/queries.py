from dataclasses import dataclass, field
from typing import Callable, Dict, List

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    broadcast,
    col,
    count,
    dense_rank,
    lit,
    max as spark_max,
    min as spark_min,
    sum as spark_sum,
)
from pyspark.sql.window import Window


@dataclass
class DataFrameQuerySpec:
    query_id: str
    title: str
    build_query: Callable[[DataFrame, DataFrame, str, str], DataFrame]
    conf_overrides: Dict[str, str] = field(default_factory=dict)


def q1_complex_filter(trips: DataFrame, zones: DataFrame, start_date: str, end_date: str) -> DataFrame:
    return trips.filter(
        (col("pickup_hour").between(18, 23))
        & (col("trip_distance") > 10)
        & (col("total_amount") > 60)
        & (col("trip_duration_min") > 20)
    ).select(
        "pickup_datetime",
        "dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "total_amount",
        "trip_duration_min",
    )


def q2_daily_aggregation(trips: DataFrame, zones: DataFrame, start_date: str, end_date: str) -> DataFrame:
    return (
        trips.groupBy("pickup_date")
        .agg(
            spark_sum("total_amount").alias("total_revenue"),
            avg("trip_distance").alias("avg_distance"),
            count("*").alias("trip_count"),
            spark_max("total_amount").alias("max_amount"),
            spark_min("total_amount").alias("min_amount"),
        )
        .orderBy("pickup_date")
    )


def q3_group_multi_attributes(
    trips: DataFrame, zones: DataFrame, start_date: str, end_date: str
) -> DataFrame:
    return (
        trips.groupBy("pickup_hour", "payment_type")
        .agg(
            count("*").alias("trip_count"),
            spark_sum("total_amount").alias("revenue"),
            avg("tip_amount").alias("avg_tip"),
        )
        .orderBy("pickup_hour", "payment_type")
    )


def q4_sorting_and_ranking(trips: DataFrame, zones: DataFrame, start_date: str, end_date: str) -> DataFrame:
    zone_revenue = (
        trips.join(zones, trips.PULocationID == zones.LocationID, "left")
        .groupBy("Zone", "Borough")
        .agg(spark_sum("total_amount").alias("revenue"))
    )
    rank_window = Window.orderBy(col("revenue").desc())
    return (
        zone_revenue.withColumn("zone_rank", dense_rank().over(rank_window))
        .orderBy("zone_rank", "Zone")
        .limit(20)
    )


def q5_window_moving_average(
    trips: DataFrame, zones: DataFrame, start_date: str, end_date: str
) -> DataFrame:
    hourly = (
        trips.groupBy("pickup_date", "pickup_hour")
        .agg(count("*").alias("trip_count"))
        .orderBy("pickup_date", "pickup_hour")
    )
    moving_window = Window.orderBy("pickup_date", "pickup_hour").rowsBetween(-6, 0)
    return hourly.withColumn("moving_avg_7h", avg("trip_count").over(moving_window))


def q6_window_cumulative_revenue(
    trips: DataFrame, zones: DataFrame, start_date: str, end_date: str
) -> DataFrame:
    daily_zone = (
        trips.join(zones, trips.PULocationID == zones.LocationID, "left")
        .groupBy("Zone", "pickup_date")
        .agg(spark_sum("total_amount").alias("daily_revenue"))
    )
    cumulative_window = (
        Window.partitionBy("Zone")
        .orderBy("pickup_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        daily_zone.withColumn(
            "cumulative_revenue",
            spark_sum("daily_revenue").over(cumulative_window),
        )
        .orderBy("Zone", "pickup_date")
    )


def q7_nested_subquery(
    trips: DataFrame, zones: DataFrame, start_date: str, end_date: str
) -> DataFrame:
    zone_tip_rates = (
        trips.join(zones, trips.PULocationID == zones.LocationID, "left")
        .groupBy("Zone", "Borough")
        .agg(
            (spark_sum("tip_amount") / spark_sum("fare_amount")).alias("tip_rate"),
            count("*").alias("trip_count"),
        )
        .filter(col("trip_count") >= 1000)
    )
    global_avg = zone_tip_rates.agg(avg("tip_rate").alias("global_tip_rate"))
    return (
        zone_tip_rates.crossJoin(global_avg)
        .filter(col("tip_rate") > col("global_tip_rate"))
        .orderBy(col("tip_rate").desc())
        .select("Zone", "Borough", "trip_count", "tip_rate", "global_tip_rate")
    )


def q8_broadcast_join(
    trips: DataFrame, zones: DataFrame, start_date: str, end_date: str
) -> DataFrame:
    return (
        trips.join(broadcast(zones), trips.PULocationID == zones.LocationID, "inner")
        .groupBy("Borough", "pickup_hour")
        .agg(
            count("*").alias("trip_count"),
            spark_sum("total_amount").alias("revenue"),
        )
        .orderBy("Borough", "pickup_hour")
    )


def q9_sort_merge_join(
    trips: DataFrame, zones: DataFrame, start_date: str, end_date: str
) -> DataFrame:
    return (
        trips.hint("merge")
        .join(
            zones.hint("merge"),
            trips.PULocationID == zones.LocationID,
            "inner",
        )
        .groupBy("Borough", "pickup_hour")
        .agg(
            count("*").alias("trip_count"),
            spark_sum("total_amount").alias("revenue"),
        )
        .orderBy("Borough", "pickup_hour")
    )


def q10_partition_pruning_and_cache(
    trips: DataFrame, zones: DataFrame, start_date: str, end_date: str
) -> DataFrame:
    pruned = trips.filter(
        (col("pickup_date") >= lit(start_date)) & (col("pickup_date") <= lit(end_date))
    )
    cached = pruned.cache()
    cached.count()  # materialize cache before the measured aggregation action
    return (
        cached.groupBy("pickup_date")
        .agg(
            count("*").alias("trip_count"),
            spark_sum("total_amount").alias("total_revenue"),
            avg("trip_duration_min").alias("avg_duration_min"),
        )
        .orderBy("pickup_date")
    )


def get_dataframe_query_specs() -> List[DataFrameQuerySpec]:
    return [
        DataFrameQuerySpec("Q1", "Complex filter conditions", q1_complex_filter),
        DataFrameQuerySpec("Q2", "Daily aggregations", q2_daily_aggregation),
        DataFrameQuerySpec("Q3", "Group by multiple attributes", q3_group_multi_attributes),
        DataFrameQuerySpec("Q4", "Sorting and ranking", q4_sorting_and_ranking),
        DataFrameQuerySpec("Q5", "Window moving average", q5_window_moving_average),
        DataFrameQuerySpec("Q6", "Window cumulative revenue", q6_window_cumulative_revenue),
        DataFrameQuerySpec("Q7", "Nested subquery analysis", q7_nested_subquery),
        DataFrameQuerySpec("Q8", "Broadcast join optimization", q8_broadcast_join),
        DataFrameQuerySpec(
            "Q9",
            "Sort-merge join optimization",
            q9_sort_merge_join,
            conf_overrides={"spark.sql.autoBroadcastJoinThreshold": "-1"},
        ),
        DataFrameQuerySpec("Q10", "Partition pruning and caching", q10_partition_pruning_and_cache),
    ]

