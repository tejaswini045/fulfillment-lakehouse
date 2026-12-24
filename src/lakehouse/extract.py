"""Incremental extraction: source systems -> landing zone (JSON lines).

In Azure this step is the Data Factory pipeline in infra/adf. Both write the same layout,
landing/<object>/batch_id=<date>/, so everything downstream is identical.
"""

import json
import os
import shutil
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from . import config, sources
from .simulate import iso

EPOCH = "1970-01-01T00:00:00Z"


def _state_file() -> Path:
    return Path(config.lake_root()) / "control" / "watermarks.json"


def read_watermarks() -> dict[str, str]:
    path = _state_file()
    return json.loads(path.read_text()) if path.exists() else {}


def commit_watermarks(high: str):
    """Called only after the whole batch has passed its checks.

    If a run fails half way, the watermark stays put and the next run reads the window again.
    """
    path = _state_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({o.name: high for o in config.OBJECTS}, indent=2))
    os.replace(tmp, path)


def _encode(value):
    if isinstance(value, datetime):
        return iso(value)
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(type(value))


def _rows(obj, low: str, high: str):
    if obj.system == "postgres":
        with psycopg.connect(config.postgres_dsn(), row_factory=dict_row) as conn:
            # A server-side cursor streams rows instead of loading the table into memory.
            with conn.cursor(name=f"extract_{obj.name}") as cur:
                cur.itersize = 10_000
                cur.execute(f"SELECT * FROM {obj.name} WHERE updated_at > %s AND updated_at <= %s", (low, high))
                yield from cur
    else:
        yield from sources.shipments().changed(low, high)


def extract(batch_id: str, high: str) -> dict[str, int]:
    marks, counts = read_watermarks(), {}
    for obj in config.OBJECTS:
        low = marks.get(obj.name, EPOCH)
        if low != EPOCH:
            parsed = datetime.strptime(low, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            low = iso(parsed - timedelta(minutes=config.WATERMARK_OVERLAP_MINUTES))
        folder = Path(config.lake_root()) / "landing" / obj.name / f"batch_id={batch_id}"
        shutil.rmtree(folder, ignore_errors=True)  # a re-run replaces its own files
        folder.mkdir(parents=True)
        counts[obj.name] = 0
        with open(folder / "part-000.json", "w", encoding="utf-8") as fh:
            for row in _rows(obj, low, high):
                fh.write(json.dumps(row, default=_encode) + "\n")
                counts[obj.name] += 1
    return counts
