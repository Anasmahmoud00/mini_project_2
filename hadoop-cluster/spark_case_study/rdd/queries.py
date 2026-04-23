from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Any, Callable, Dict, List

from pyspark import StorageLevel

from common.metrics import rdd_lineage_string


@dataclass
class RDDQueryOutput:
    row_count: int
    preview: List[Dict[str, Any]]
    lineage: str


@dataclass
class RDDQuerySpec:
    query_id: str
    title: str
    run_query: Callable[..., RDDQueryOutput]


def _to_date(value) -> date:
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def _safe_float(value, default=0.0) -> float:
    if value is None:
        return default
    return float(value)


def _safe_int(value, default=0) -> int:
    if value is None:
        return default
    return int(value)


def q1_complex_filter(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    pipeline = trips_rdd.filter(
        lambda r: 18 <= _safe_int(r["pickup_hour"]) <= 23
        and _safe_float(r["trip_distance"]) > 10
        and _safe_float(r["total_amount"]) > 60
        and _safe_float(r["trip_duration_min"]) > 20
    )
    lineage = rdd_lineage_string(pipeline)
    row_count = pipeline.count()
    preview = pipeline.take(preview_rows)
    return RDDQueryOutput(row_count=row_count, preview=preview, lineage=lineage)


def q2_daily_aggregation(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    aggregated = (
        trips_rdd.map(
            lambda r: (
                str(r["pickup_date"]),
                (
                    _safe_float(r["total_amount"]),
                    _safe_float(r["trip_distance"]),
                    1,
                    _safe_float(r["total_amount"]),
                    _safe_float(r["total_amount"]),
                ),
            )
        )
        .reduceByKey(
            lambda a, b: (
                a[0] + b[0],
                a[1] + b[1],
                a[2] + b[2],
                max(a[3], b[3]),
                min(a[4], b[4]),
            )
        )
        .map(
            lambda x: {
                "pickup_date": x[0],
                "total_revenue": x[1][0],
                "avg_distance": x[1][1] / x[1][2] if x[1][2] else 0.0,
                "trip_count": x[1][2],
                "max_amount": x[1][3],
                "min_amount": x[1][4],
            }
        )
        .sortBy(lambda x: x["pickup_date"])
    )
    lineage = rdd_lineage_string(aggregated)
    row_count = aggregated.count()
    preview = aggregated.take(preview_rows)
    return RDDQueryOutput(row_count=row_count, preview=preview, lineage=lineage)


def q3_group_multi_attributes(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    grouped = (
        trips_rdd.map(
            lambda r: (
                (_safe_int(r["pickup_hour"]), str(r["payment_type"])),
                (1, _safe_float(r["total_amount"]), _safe_float(r["tip_amount"])),
            )
        )
        .reduceByKey(
            lambda a, b: (
                a[0] + b[0],
                a[1] + b[1],
                a[2] + b[2],
            )
        )
        .map(
            lambda x: {
                "pickup_hour": x[0][0],
                "payment_type": x[0][1],
                "trip_count": x[1][0],
                "revenue": x[1][1],
                "avg_tip": x[1][2] / x[1][0] if x[1][0] else 0.0,
            }
        )
        .sortBy(lambda x: (x["pickup_hour"], x["payment_type"]))
    )
    lineage = rdd_lineage_string(grouped)
    row_count = grouped.count()
    preview = grouped.take(preview_rows)
    return RDDQueryOutput(row_count=row_count, preview=preview, lineage=lineage)


def q4_sorting_and_ranking(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    zone_lookup = zone_broadcast.value
    ranked = (
        trips_rdd.map(lambda r: (_safe_int(r["PULocationID"]), _safe_float(r["total_amount"])))
        .reduceByKey(lambda a, b: a + b)
        .map(
            lambda x: {
                "LocationID": x[0],
                "Zone": zone_lookup.get(x[0], {}).get("Zone", "Unknown"),
                "Borough": zone_lookup.get(x[0], {}).get("Borough", "Unknown"),
                "revenue": x[1],
            }
        )
        .sortBy(lambda x: -x["revenue"])
        .zipWithIndex()
        .map(
            lambda x: {
                "zone_rank": x[1] + 1,
                "LocationID": x[0]["LocationID"],
                "Zone": x[0]["Zone"],
                "Borough": x[0]["Borough"],
                "revenue": x[0]["revenue"],
            }
        )
        .filter(lambda x: x["zone_rank"] <= 20)
    )
    lineage = rdd_lineage_string(ranked)
    row_count = ranked.count()
    preview = ranked.take(preview_rows)
    return RDDQueryOutput(row_count=row_count, preview=preview, lineage=lineage)


def q5_window_moving_average(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    hourly = (
        trips_rdd.map(
            lambda r: (
                (str(r["pickup_date"]), _safe_int(r["pickup_hour"])),
                1,
            )
        )
        .reduceByKey(lambda a, b: a + b)
        .map(lambda x: {"pickup_date": x[0][0], "pickup_hour": x[0][1], "trip_count": x[1]})
        .sortBy(lambda x: (x["pickup_date"], x["pickup_hour"]))
    )
    lineage = rdd_lineage_string(hourly)
    ordered = hourly.collect()

    output = []
    rolling_counts = []
    for record in ordered:
        rolling_counts.append(record["trip_count"])
        if len(rolling_counts) > 7:
            rolling_counts.pop(0)
        output.append(
            {
                "pickup_date": record["pickup_date"],
                "pickup_hour": record["pickup_hour"],
                "trip_count": record["trip_count"],
                "moving_avg_7h": sum(rolling_counts) / float(len(rolling_counts)),
            }
        )

    return RDDQueryOutput(
        row_count=len(output),
        preview=output[:preview_rows],
        lineage=lineage,
    )


def q6_window_cumulative_revenue(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    zone_lookup = zone_broadcast.value
    daily_zone = (
        trips_rdd.map(
            lambda r: (
                (
                    zone_lookup.get(_safe_int(r["PULocationID"]), {}).get("Zone", "Unknown"),
                    str(r["pickup_date"]),
                ),
                _safe_float(r["total_amount"]),
            )
        )
        .reduceByKey(lambda a, b: a + b)
        .map(lambda x: (x[0][0], (x[0][1], x[1])))
        .groupByKey()
    )
    lineage = rdd_lineage_string(daily_zone)

    def cumulative_for_zone(zone_item):
        zone, date_revenues = zone_item
        cumulative = 0.0
        out = []
        for pickup_date, revenue in sorted(list(date_revenues), key=lambda x: x[0]):
            cumulative += revenue
            out.append(
                {
                    "Zone": zone,
                    "pickup_date": pickup_date,
                    "daily_revenue": revenue,
                    "cumulative_revenue": cumulative,
                }
            )
        return out

    flattened = daily_zone.flatMap(cumulative_for_zone).sortBy(lambda x: (x["Zone"], x["pickup_date"]))
    row_count = flattened.count()
    preview = flattened.take(preview_rows)
    return RDDQueryOutput(row_count=row_count, preview=preview, lineage=lineage)


def q7_nested_subquery(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    zone_lookup = zone_broadcast.value
    zone_stats = (
        trips_rdd.map(
            lambda r: (
                zone_lookup.get(_safe_int(r["PULocationID"]), {}).get("Zone", "Unknown"),
                (_safe_float(r["tip_amount"]), _safe_float(r["fare_amount"]), 1),
            )
        )
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))
        .filter(lambda x: x[1][2] >= 1000 and x[1][1] > 0)
        .map(
            lambda x: (
                x[0],
                {
                    "trip_count": x[1][2],
                    "tip_rate": x[1][0] / x[1][1] if x[1][1] else 0.0,
                },
            )
        )
    )
    lineage = rdd_lineage_string(zone_stats)
    collected = zone_stats.collect()
    if not collected:
        return RDDQueryOutput(row_count=0, preview=[], lineage=lineage)

    global_tip_rate = sum(item[1]["tip_rate"] for item in collected) / float(len(collected))
    result = [
        {
            "Zone": zone,
            "trip_count": data["trip_count"],
            "tip_rate": data["tip_rate"],
            "global_tip_rate": global_tip_rate,
        }
        for zone, data in collected
        if data["tip_rate"] > global_tip_rate
    ]
    result.sort(key=lambda x: x["tip_rate"], reverse=True)
    return RDDQueryOutput(row_count=len(result), preview=result[:preview_rows], lineage=lineage)


def q8_broadcast_join(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    zone_lookup = zone_broadcast.value
    pipeline = (
        trips_rdd.map(
            lambda r: (
                (
                    zone_lookup.get(_safe_int(r["PULocationID"]), {}).get("Borough", "Unknown"),
                    _safe_int(r["pickup_hour"]),
                ),
                (1, _safe_float(r["total_amount"])),
            )
        )
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(
            lambda x: {
                "Borough": x[0][0],
                "pickup_hour": x[0][1],
                "trip_count": x[1][0],
                "revenue": x[1][1],
            }
        )
        .sortBy(lambda x: (x["Borough"], x["pickup_hour"]))
    )
    lineage = rdd_lineage_string(pipeline)
    row_count = pipeline.count()
    preview = pipeline.take(preview_rows)
    return RDDQueryOutput(row_count=row_count, preview=preview, lineage=lineage)


def q9_shuffle_join(trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows):
    zone_pairs = zones_rdd.map(
        lambda z: (_safe_int(z["LocationID"]), (z["Borough"], z["Zone"]))
    )
    trip_pairs = trips_rdd.map(
        lambda r: (
            _safe_int(r["PULocationID"]),
            (_safe_int(r["pickup_hour"]), _safe_float(r["total_amount"])),
        )
    )
    pipeline = (
        trip_pairs.join(zone_pairs)
        .map(
            lambda x: (
                (x[1][1][0], x[1][0][0]),  # (Borough, pickup_hour)
                (1, x[1][0][1]),
            )
        )
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
        .map(
            lambda x: {
                "Borough": x[0][0],
                "pickup_hour": x[0][1],
                "trip_count": x[1][0],
                "revenue": x[1][1],
            }
        )
        .sortBy(lambda x: (x["Borough"], x["pickup_hour"]))
    )
    lineage = rdd_lineage_string(pipeline)
    row_count = pipeline.count()
    preview = pipeline.take(preview_rows)
    return RDDQueryOutput(row_count=row_count, preview=preview, lineage=lineage)


def q10_partition_pruning_and_cache(
    trips_rdd, zones_rdd, zone_broadcast, start_date, end_date, preview_rows
):
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)

    filtered = trips_rdd.filter(
        lambda r: start <= _to_date(r["pickup_date"]) <= end
    ).persist(StorageLevel.MEMORY_AND_DISK)
    filtered.count()  # materialize cache

    pipeline = (
        filtered.map(
            lambda r: (
                str(r["pickup_date"]),
                (1, _safe_float(r["total_amount"]), _safe_float(r["trip_duration_min"])),
            )
        )
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))
        .map(
            lambda x: {
                "pickup_date": x[0],
                "trip_count": x[1][0],
                "total_revenue": x[1][1],
                "avg_duration_min": x[1][2] / x[1][0] if x[1][0] else 0.0,
            }
        )
        .sortBy(lambda x: x["pickup_date"])
    )
    lineage = rdd_lineage_string(pipeline)
    row_count = pipeline.count()
    preview = pipeline.take(preview_rows)
    filtered.unpersist()
    return RDDQueryOutput(row_count=row_count, preview=preview, lineage=lineage)


def get_rdd_query_specs() -> List[RDDQuerySpec]:
    return [
        RDDQuerySpec("Q1", "Complex filter conditions", q1_complex_filter),
        RDDQuerySpec("Q2", "Daily aggregations", q2_daily_aggregation),
        RDDQuerySpec("Q3", "Group by multiple attributes", q3_group_multi_attributes),
        RDDQuerySpec("Q4", "Sorting and ranking", q4_sorting_and_ranking),
        RDDQuerySpec("Q5", "Window moving average", q5_window_moving_average),
        RDDQuerySpec("Q6", "Window cumulative revenue", q6_window_cumulative_revenue),
        RDDQuerySpec("Q7", "Nested subquery analysis", q7_nested_subquery),
        RDDQuerySpec("Q8", "Broadcast-style join", q8_broadcast_join),
        RDDQuerySpec("Q9", "Shuffle join", q9_shuffle_join),
        RDDQuerySpec("Q10", "Partition filter and caching", q10_partition_pruning_and_cache),
    ]

