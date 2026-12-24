"""Settings and the metadata that drives the pipeline.

Adding a new source table means adding one entry to OBJECTS, not writing a new job.
"""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class SourceObject:
    name: str
    system: str  # "postgres" or "mongo"
    keys: tuple[str, ...]


OBJECTS = [
    SourceObject("supplier", "postgres", ("supplier_id",)),
    SourceObject("supplier_link", "postgres", ("upstream_id", "downstream_id")),
    SourceObject("product", "postgres", ("product_id",)),
    SourceObject("product_supplier", "postgres", ("product_id", "supplier_id")),
    SourceObject("warehouse", "postgres", ("warehouse_id",)),
    SourceObject("customer", "postgres", ("customer_id",)),
    SourceObject("sales_order", "postgres", ("order_id",)),
    SourceObject("order_line", "postgres", ("order_id", "line_no")),
    SourceObject("shipment", "mongo", ("shipment_id",)),
]

# Delivery target per stage, in hours. Together they make the 5-day customer promise.
STAGE_TARGET_HOURS = {"warehouse": 36, "linehaul": 60, "last_mile": 24}

# Re-read this much of the previous window on every run. A transaction can commit after we
# read but carry an earlier updated_at; the overlap picks it up and MERGE removes the repeats.
WATERMARK_OVERLAP_MINUTES = 30

# Fail the run if more than this share of a batch's records is quarantined.
MAX_QUARANTINE_RATE = 0.05


def lake_root() -> str:
    return os.environ.get("LAKE_ROOT", "data/lake").rstrip("/")


def table_format() -> str:
    """'delta' everywhere that matters; 'parquet' is an offline fallback for quick local work."""
    return os.environ.get("TABLE_FORMAT", "delta")


def postgres_dsn() -> str:
    return os.environ.get("POSTGRES_DSN", "postgresql://oms:oms@localhost:5432/oms")


def mongo_uri() -> str:
    return os.environ.get("MONGO_URI", "mongodb://localhost:27017")
