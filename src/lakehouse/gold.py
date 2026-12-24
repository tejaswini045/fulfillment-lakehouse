"""Silver -> gold: a star schema for analysis, plus the cube and marts built from it.

  fact_order_line   one row per order line          (transaction fact)
  fact_shipment     one row per shipment            (accumulating snapshot: updated as it moves)
  dim_customer, dim_product                         (SCD type 2: history is kept)
  dim_warehouse, dim_carrier, dim_date              (type 1)
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import STAGE_TARGET_HOURS
from .store import Lake

BEGINNING, END = "1900-01-01 00:00:00", "9999-12-31 00:00:00"


def apply_scd2(lake: Lake, source: DataFrame, name: str, key: str, tracked: list[str]):
    """Close the old version of a changed row and add a new one.

    The surrogate key is a hash of (business key, valid_from), so a re-run produces the same key
    and the upsert changes nothing.
    """
    hashed = source.select(
        key, *tracked, "updated_at",
        F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in tracked]), 256)
        .alias("row_hash"),
    )

    def version(df, valid_from):
        return df.withColumn("valid_from", valid_from).select(
            F.xxhash64(key, "valid_from").alias(f"{name}_sk"), key, *tracked, "row_hash", "valid_from",
            F.lit(END).cast("timestamp").alias("valid_to"), F.lit(True).alias("is_current"),
        )

    table, start = f"gold.dim_{name}", F.lit(BEGINNING).cast("timestamp")
    if not lake.exists(table):
        lake.overwrite(version(hashed, start), table)
        return
    current = lake.read(table).where("is_current")
    old = current.select(key, F.col("row_hash").alias("old_hash"), F.col("valid_from").alias("old_from"))
    joined = hashed.join(old, key, "left")
    brand_new = version(joined.where("old_hash IS NULL"), start)
    changed = joined.where("old_hash <> row_hash AND updated_at > old_from")
    closed = (
        current.join(changed.select(key, "updated_at"), key)
        .withColumn("valid_to", F.col("updated_at")).withColumn("is_current", F.lit(False)).drop("updated_at")
    )
    rows = brand_new.unionByName(version(changed, F.col("updated_at"))).unionByName(closed)
    lake.upsert(rows, table, [f"{name}_sk"])


def as_of(fact: DataFrame, dim: DataFrame, key: str, sk: str, extra: list[str] = ()) -> DataFrame:
    """Attach the dimension version that was true when the order was placed."""
    d = dim.select(F.col(key).alias("_k"), sk, "valid_from", "valid_to", *extra)
    on = (F.col(key) == F.col("_k")) & (F.col("order_ts") >= F.col("valid_from")) & (F.col("order_ts") < F.col("valid_to"))
    return fact.join(d, on, "left").drop("_k", "valid_from", "valid_to").fillna(-1, [sk])


def load_dimensions(lake: Lake):
    apply_scd2(lake, lake.read("silver.customer"), "customer", "customer_id", ["customer_name", "segment", "city"])
    apply_scd2(lake, lake.read("silver.product"), "product", "product_id",
               ["product_name", "category", "unit_cost", "unit_price"])
    lake.overwrite(lake.read("silver.warehouse").select("warehouse_id", "city", "state"), "gold.dim_warehouse")
    lake.overwrite(lake.read("silver.shipment").select("carrier_code").distinct(), "gold.dim_carrier")
    dates = lake.spark.sql("SELECT explode(sequence(DATE'2026-01-01', DATE'2027-12-31')) AS date")
    lake.overwrite(
        dates.select(
            F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
            F.year("date").alias("year"), F.quarter("date").alias("quarter"),
            F.date_format("date", "yyyy-MM").alias("month"), F.date_format("date", "EEEE").alias("weekday"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        ),
        "gold.dim_date",
    )


def load_facts(lake: Lake, batch_id: str):
    """Only orders touched by this batch are recalculated, then merged."""
    touched = None
    for name in ("sales_order", "order_line", "shipment", "shipment_event"):
        ids = lake.read(f"silver.{name}").where(F.col("_batch_id") == batch_id).select("order_id")
        touched = ids if touched is None else touched.union(ids)
    touched = touched.distinct()
    orders = (
        lake.read("silver.sales_order").join(touched, "order_id", "left_semi")
        .select("order_id", "customer_id", "warehouse_id", "order_ts", "promised_ts", "status")
        .withColumn("order_date_key", F.date_format("order_ts", "yyyyMMdd").cast("int"))
    )

    lines = lake.read("silver.order_line").select("order_id", "line_no", "product_id", "quantity", "unit_price", "discount")
    fact = lines.join(orders, "order_id")
    fact = as_of(fact, lake.read("gold.dim_customer"), "customer_id", "customer_sk")
    fact = as_of(fact, lake.read("gold.dim_product").withColumnRenamed("unit_cost", "cost_then"),
                 "product_id", "product_sk", ["cost_then"])
    revenue = F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount")), 2).cast("decimal(14,2)")
    lake.upsert(
        fact.withColumn("revenue", revenue)
        .withColumn("margin", (F.col("revenue") - F.col("quantity") * F.col("cost_then")).cast("decimal(14,2)"))
        .select("order_id", "line_no", "order_date_key", "customer_sk", "product_sk", "product_id", "warehouse_id",
                "status", "quantity", "revenue", "margin"),
        "gold.fact_order_line", ["order_id", "line_no"],
    )

    first = lambda kind: F.min(F.when(F.col("event_type") == kind, F.col("event_ts")))
    scans = (
        lake.read("silver.shipment_event").join(touched, "order_id", "left_semi").groupBy("shipment_id").agg(
            first("PICKED").alias("picked_ts"), first("HANDED_TO_CARRIER").alias("handed_ts"),
            first("OUT_FOR_DELIVERY").alias("out_ts"), first("DELIVERED").alias("delivered_ts"),
        )
    )
    hours = lambda a, b: F.round((F.unix_timestamp(b) - F.unix_timestamp(a)) / 3600, 2)
    ship = (
        lake.read("silver.shipment").select("shipment_id", "order_id", "carrier_code", "weight_kg")
        .join(orders, "order_id").join(scans, "shipment_id", "left")
        .withColumn("warehouse_hours", hours("order_ts", "handed_ts"))
        .withColumn("linehaul_hours", hours("handed_ts", "out_ts"))
        .withColumn("last_mile_hours", hours("out_ts", "delivered_ts"))
        .withColumn("is_late", F.col("delivered_ts") > F.col("promised_ts"))  # NULL until delivered
    )
    # Blame a late delivery on the stage that ran furthest past its own target.
    over = {s: F.coalesce(F.col(f"{s}_hours") - t, F.lit(-9999.0)) for s, t in STAGE_TARGET_HOURS.items()}
    worst = F.greatest(*over.values())
    cause = F.coalesce(*[F.when(v == worst, F.lit(s)) for s, v in over.items()])
    ship = as_of(ship, lake.read("gold.dim_customer"), "customer_id", "customer_sk")
    lake.upsert(
        ship.withColumn("late_cause", F.when(F.col("is_late"), cause)).select(
            "shipment_id", "order_id", "order_date_key", "customer_sk", "warehouse_id", "carrier_code", "weight_kg",
            "order_ts", "promised_ts", "picked_ts", "handed_ts", "out_ts", "delivered_ts",
            "warehouse_hours", "linehaul_hours", "last_mile_hours", "is_late", "late_cause",
        ),
        "gold.fact_shipment", ["shipment_id"],
    )


def build_marts(lake: Lake):
    base = (
        lake.read("gold.fact_shipment")
        .join(lake.read("gold.dim_date").select("date_key", "month"), F.col("order_date_key") == F.col("date_key"))
        .join(lake.read("gold.dim_warehouse").select("warehouse_id", F.col("city").alias("warehouse")), "warehouse_id")
    )
    # An OLAP cube: every combination of month, warehouse and carrier, subtotals included.
    dims = ["month", "warehouse", "carrier_code"]
    cube = base.cube(*dims).agg(
        F.grouping_id().alias("grouping_level"),
        F.count("*").alias("shipments"),
        F.count("delivered_ts").alias("delivered"),
        F.sum(F.col("is_late").cast("int")).alias("late"),
        F.round(F.avg("warehouse_hours"), 1).alias("avg_warehouse_hours"),
        F.round(F.avg("linehaul_hours"), 1).alias("avg_linehaul_hours"),
        F.round(F.avg("last_mile_hours"), 1).alias("avg_last_mile_hours"),
    ).withColumn("late_rate", F.round(F.col("late") / F.col("delivered"), 4))
    lake.overwrite(cube.fillna("ALL", dims), "gold.cube_delivery")

    lake.overwrite(
        base.where("is_late").groupBy("month", "warehouse", "carrier_code", "late_cause").agg(F.count("*").alias("late")),
        "gold.mart_late_causes",
    )
