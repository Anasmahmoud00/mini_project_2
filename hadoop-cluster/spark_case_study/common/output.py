import csv
import json
import os
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, Iterable, List


def uri_to_local_path(path: str) -> str:
    if path.startswith("file://"):
        return path.replace("file://", "", 1)
    return path


def ensure_output_directories(base_output_path: str) -> Dict[str, str]:
    root = uri_to_local_path(base_output_path)
    directories = {
        "root": root,
        "plans_df": os.path.join(root, "plans", "dataframe"),
        "plans_sql": os.path.join(root, "plans", "sql"),
        "plans_rdd": os.path.join(root, "plans", "rdd"),
        "preview_df": os.path.join(root, "previews", "dataframe"),
        "preview_sql": os.path.join(root, "previews", "sql"),
        "preview_rdd": os.path.join(root, "previews", "rdd"),
        "metrics": os.path.join(root, "metrics"),
    }
    for path in directories.values():
        os.makedirs(path, exist_ok=True)
    return directories


def to_json_compatible(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: to_json_compatible(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_json_compatible(item) for item in value]
    if isinstance(value, tuple):
        return [to_json_compatible(item) for item in value]
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def write_text(path: str, content: str) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(content)


def write_json(path: str, payload: Any) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(to_json_compatible(payload), handle, indent=2)


def write_metrics_csv(path: str, rows: Iterable[Dict[str, Any]]) -> None:
    data = list(rows)
    if not data:
        return
    fieldnames: List[str] = sorted({key for row in data for key in row.keys()})
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)

