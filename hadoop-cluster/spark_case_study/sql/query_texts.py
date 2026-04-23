from dataclasses import dataclass, field
from typing import Dict, List


@dataclass
class SQLQuerySpec:
    query_id: str
    title: str
    sql: str
    conf_overrides: Dict[str, str] = field(default_factory=dict)
    setup_statements: List[str] = field(default_factory=list)
    cleanup_statements: List[str] = field(default_factory=list)


def get_sql_query_specs(start_date: str, end_date: str) -> List[SQLQuerySpec]:
    return [
        SQLQuerySpec(
            query_id="Q1",
            title="Complex filter conditions",
            sql="""
                SELECT pickup_datetime, dropoff_datetime, PULocationID, DOLocationID,
                       trip_distance, total_amount, trip_duration_min
                FROM trips
                WHERE pickup_hour BETWEEN 18 AND 23
                  AND trip_distance > 10
                  AND total_amount > 60
                  AND trip_duration_min > 20
            """,
        ),
        SQLQuerySpec(
            query_id="Q2",
            title="Daily aggregations",
            sql="""
                SELECT pickup_date,
                       SUM(total_amount) AS total_revenue,
                       AVG(trip_distance) AS avg_distance,
                       COUNT(*) AS trip_count,
                       MAX(total_amount) AS max_amount,
                       MIN(total_amount) AS min_amount
                FROM trips
                GROUP BY pickup_date
                ORDER BY pickup_date
            """,
        ),
        SQLQuerySpec(
            query_id="Q3",
            title="Group by multiple attributes",
            sql="""
                SELECT pickup_hour,
                       payment_type,
                       COUNT(*) AS trip_count,
                       SUM(total_amount) AS revenue,
                       AVG(tip_amount) AS avg_tip
                FROM trips
                GROUP BY pickup_hour, payment_type
                ORDER BY pickup_hour, payment_type
            """,
        ),
        SQLQuerySpec(
            query_id="Q4",
            title="Sorting and ranking",
            sql="""
                SELECT Zone,
                       Borough,
                       revenue,
                       DENSE_RANK() OVER (ORDER BY revenue DESC) AS zone_rank
                FROM (
                    SELECT z.Zone,
                           z.Borough,
                           SUM(t.total_amount) AS revenue
                    FROM trips t
                    LEFT JOIN zones z
                      ON t.PULocationID = z.LocationID
                    GROUP BY z.Zone, z.Borough
                ) ranked
                ORDER BY zone_rank, Zone
                LIMIT 20
            """,
        ),
        SQLQuerySpec(
            query_id="Q5",
            title="Window moving average",
            sql="""
                SELECT pickup_date,
                       pickup_hour,
                       trip_count,
                       AVG(trip_count) OVER (
                           ORDER BY pickup_date, pickup_hour
                           ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
                       ) AS moving_avg_7h
                FROM (
                    SELECT pickup_date,
                           pickup_hour,
                           COUNT(*) AS trip_count
                    FROM trips
                    GROUP BY pickup_date, pickup_hour
                ) h
                ORDER BY pickup_date, pickup_hour
            """,
        ),
        SQLQuerySpec(
            query_id="Q6",
            title="Window cumulative revenue",
            sql="""
                SELECT Zone,
                       pickup_date,
                       daily_revenue,
                       SUM(daily_revenue) OVER (
                           PARTITION BY Zone
                           ORDER BY pickup_date
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                       ) AS cumulative_revenue
                FROM (
                    SELECT z.Zone,
                           t.pickup_date,
                           SUM(t.total_amount) AS daily_revenue
                    FROM trips t
                    LEFT JOIN zones z
                      ON t.PULocationID = z.LocationID
                    GROUP BY z.Zone, t.pickup_date
                ) daily
                ORDER BY Zone, pickup_date
            """,
        ),
        SQLQuerySpec(
            query_id="Q7",
            title="Nested subquery analysis",
            sql="""
                SELECT Zone, Borough, trip_count, tip_rate, global_tip_rate
                FROM (
                    SELECT stats.Zone,
                           stats.Borough,
                           stats.trip_count,
                           stats.tip_rate,
                           global_avg.global_tip_rate
                    FROM (
                        SELECT z.Zone,
                               z.Borough,
                               COUNT(*) AS trip_count,
                               SUM(t.tip_amount) / SUM(t.fare_amount) AS tip_rate
                        FROM trips t
                        LEFT JOIN zones z
                          ON t.PULocationID = z.LocationID
                        GROUP BY z.Zone, z.Borough
                        HAVING COUNT(*) >= 1000
                    ) stats
                    CROSS JOIN (
                        SELECT AVG(tip_rate) AS global_tip_rate
                        FROM (
                            SELECT z.Zone,
                                   SUM(t.tip_amount) / SUM(t.fare_amount) AS tip_rate
                            FROM trips t
                            LEFT JOIN zones z
                              ON t.PULocationID = z.LocationID
                            GROUP BY z.Zone
                            HAVING COUNT(*) >= 1000
                        ) rates
                    ) global_avg
                ) final_rates
                WHERE tip_rate > global_tip_rate
                ORDER BY tip_rate DESC
            """,
        ),
        SQLQuerySpec(
            query_id="Q8",
            title="Broadcast join optimization",
            sql="""
                SELECT /*+ BROADCAST(z) */ z.Borough,
                       t.pickup_hour,
                       COUNT(*) AS trip_count,
                       SUM(t.total_amount) AS revenue
                FROM trips t
                JOIN zones z
                  ON t.PULocationID = z.LocationID
                GROUP BY z.Borough, t.pickup_hour
                ORDER BY z.Borough, t.pickup_hour
            """,
        ),
        SQLQuerySpec(
            query_id="Q9",
            title="Sort-merge join optimization",
            sql="""
                SELECT /*+ MERGE(t, z) */ z.Borough,
                       t.pickup_hour,
                       COUNT(*) AS trip_count,
                       SUM(t.total_amount) AS revenue
                FROM trips t
                JOIN zones z
                  ON t.PULocationID = z.LocationID
                GROUP BY z.Borough, t.pickup_hour
                ORDER BY z.Borough, t.pickup_hour
            """,
            conf_overrides={"spark.sql.autoBroadcastJoinThreshold": "-1"},
        ),
        SQLQuerySpec(
            query_id="Q10",
            title="Partition pruning and caching",
            setup_statements=[
                f"""
                CREATE OR REPLACE TEMP VIEW trips_pruned AS
                SELECT *
                FROM trips
                WHERE pickup_date BETWEEN DATE('{start_date}') AND DATE('{end_date}')
                """,
                "CACHE TABLE trips_pruned",
                "SELECT COUNT(*) AS materialized_count FROM trips_pruned",
            ],
            cleanup_statements=["UNCACHE TABLE IF EXISTS trips_pruned"],
            sql="""
                SELECT pickup_date,
                       COUNT(*) AS trip_count,
                       SUM(total_amount) AS total_revenue,
                       AVG(trip_duration_min) AS avg_duration_min
                FROM trips_pruned
                GROUP BY pickup_date
                ORDER BY pickup_date
            """,
        ),
    ]
