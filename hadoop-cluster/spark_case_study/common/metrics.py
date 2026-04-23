from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from time import perf_counter
from typing import Any, Dict, List


@dataclass
class Timer:
    start_time: float

    @classmethod
    def start(cls) -> "Timer":
        return cls(start_time=perf_counter())

    def elapsed_ms(self) -> float:
        return (perf_counter() - self.start_time) * 1000.0


def capture_executor_memory(spark_context) -> Dict[str, int]:
    status = spark_context._jsc.sc().getExecutorMemoryStatus()
    iterator = status.iterator()
    total_memory = 0
    remaining_memory = 0

    while iterator.hasNext():
        entry = iterator.next()
        memory_tuple = entry._2()
        # Spark returns (maxMemory, remainingMemory)
        total_memory += int(memory_tuple._1())
        remaining_memory += int(memory_tuple._2())

    return {
        "executor_total_memory_bytes": total_memory,
        "executor_remaining_memory_bytes": remaining_memory,
        "executor_used_memory_bytes": total_memory - remaining_memory,
    }


def query_execution_string(df) -> str:
    return str(df._jdf.queryExecution().toString())


def _scala_seq_to_list(scala_seq) -> List[Any]:
    items: List[Any] = []
    iterator = scala_seq.iterator()
    while iterator.hasNext():
        items.append(iterator.next())
    return items


def _node_metrics(node) -> List[Dict[str, Any]]:
    metrics: List[Dict[str, Any]] = []
    metrics_map = node.metrics()
    iterator = metrics_map.iterator()

    while iterator.hasNext():
        entry = iterator.next()
        metric_key = str(entry._1())
        metric = entry._2()
        metric_name = metric_key
        name_option = metric.name()
        if name_option.isDefined():
            metric_name = str(name_option.get())

        metrics.append(
            {
                "node": str(node.nodeName()),
                "metric_key": metric_key,
                "metric_name": metric_name.lower(),
                "value": int(metric.value()),
            }
        )
    return metrics


def _collect_plan_metrics(node) -> List[Dict[str, Any]]:
    collected = _node_metrics(node)
    for child in _scala_seq_to_list(node.children()):
        collected.extend(_collect_plan_metrics(child))
    return collected


def extract_sql_metrics(df) -> Dict[str, Any]:
    try:
        plan = df._jdf.queryExecution().executedPlan()
        metrics = _collect_plan_metrics(plan)

        shuffle_read = 0
        shuffle_write = 0
        for metric in metrics:
            name = metric["metric_name"]
            if "shuffle" in name and "read" in name:
                shuffle_read += metric["value"]
            if "shuffle" in name and "write" in name:
                shuffle_write += metric["value"]

        return {
            "shuffle_read_bytes": shuffle_read,
            "shuffle_write_bytes": shuffle_write,
            "raw_plan_metrics": metrics,
        }
    except Exception:
        return {
            "shuffle_read_bytes": 0,
            "shuffle_write_bytes": 0,
            "raw_plan_metrics": [],
        }


def rdd_lineage_string(rdd) -> str:
    lineage = rdd.toDebugString()
    if isinstance(lineage, bytes):
        return lineage.decode("utf-8", errors="replace")
    return str(lineage)


def base_metric_record(query_id: str, query_title: str, api: str) -> Dict[str, Any]:
    return {
        "query_id": query_id,
        "query_title": query_title,
        "api": api,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }
