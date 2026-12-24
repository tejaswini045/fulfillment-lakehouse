"""Checks that decide whether a batch may be trusted. Any failure stops the run."""

from datetime import datetime, timezone

from pyspark.sql import functions as F

from .config import MAX_QUARANTINE_RATE
from .store import Lake


class QualityError(RuntimeError):
    pass


def _record(lake: Lake, batch_id: str, stage: str, results: dict[str, tuple[bool, str]]):
    now = datetime.now(timezone.utc)
    rows = [(batch_id, stage, name, ok, detail, now) for name, (ok, detail) in results.items()]
    lake.upsert(
        lake.spark.createDataFrame(
            rows, "batch_id STRING, stage STRING, check_name STRING, passed BOOLEAN, detail STRING, checked_at TIMESTAMP"
        ),
        "quality.results", ["batch_id", "stage", "check_name"],
    )
    failed = {n: d for n, (ok, d) in results.items() if not ok}
    if failed:
        raise QualityError(f"{stage} checks failed for batch {batch_id}: {failed}")


def _unique(lake: Lake, table: str, keys: list[str]):
    repeats = lake.read(table).groupBy(*keys).count().where("count > 1").count()
    return repeats == 0, f"{repeats} repeated keys"


def check_silver(lake: Lake, batch_id: str):
    held = lake.read("quality.issues").where(
        (F.col("last_batch_id") == batch_id) & (F.col("status") == "open") & (F.col("rule") != "schema_drift")
    ).count()
    total = sum(
        lake.read(f"bronze.{t}").where(F.col("_batch_id") == batch_id).count() for t in ("order_line", "shipment")
    )
    orphans = lake.read("silver.order_line").join(lake.read("silver.sales_order"), "order_id", "left_anti").count()
    rate = held / total if total else 0.0
    _record(lake, batch_id, "silver", {
        "order_line_key_unique": _unique(lake, "silver.order_line", ["order_id", "line_no"]),
        "event_key_unique": _unique(lake, "silver.shipment_event", ["event_id"]),
        "order_line_has_order": (orphans == 0, f"{orphans} lines without an order"),
        "quarantine_rate": (rate <= MAX_QUARANTINE_RATE, f"{held} of {total} records ({rate:.2%})"),
    })


def check_gold(lake: Lake, batch_id: str):
    fact, silver = lake.read("gold.fact_order_line"), lake.read("silver.order_line")
    expected = silver.agg(
        F.count("*"), F.sum(F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount")), 2))
    ).first()
    actual = fact.agg(F.count("*"), F.sum("revenue"), F.sum(F.expr("int(customer_sk = -1 OR product_sk = -1)"))).first()
    ships, silver_ships = lake.read("gold.fact_shipment").count(), lake.read("silver.shipment").count()
    results = {
        "order_line_rows_match_silver": (actual[0] == expected[0], f"gold {actual[0]}, silver {expected[0]}"),
        "revenue_matches_silver": (abs(actual[1] - expected[1]) < 1, f"gold {actual[1]}, silver {expected[1]}"),
        "no_unknown_dimension_keys": (actual[2] == 0, f"{actual[2]} rows"),
        "shipment_rows_match_silver": (ships == silver_ships, f"gold {ships}, silver {silver_ships}"),
    }
    for name in ("customer", "product"):
        current = lake.read(f"gold.dim_{name}").where("is_current")
        results[f"one_current_{name}_version"] = (
            current.count() == current.select(f"{name}_id").distinct().count(), "current rows vs business keys",
        )
    _record(lake, batch_id, "gold", results)
