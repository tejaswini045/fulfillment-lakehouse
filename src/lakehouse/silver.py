"""Bronze -> silver: typed, de-duplicated, standardised, one row per business key.

Every record that breaks a rule is written to quality.issues with its key, the rule and the
original payload. Two outcomes are possible:
  repaired     the value could be fixed safely, and the record carries on
  open         the record is held back (quarantined) until it is valid or someone looks at it
A quarantined shipment becomes `resolved` by itself once its missing order arrives.
"""

from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .store import Lake

SCHEMAS = {
    "supplier": "supplier_id INT, supplier_name STRING, country STRING, updated_at TIMESTAMP",
    "supplier_link": "upstream_id INT, downstream_id INT, updated_at TIMESTAMP",
    "product": "product_id INT, product_name STRING, category STRING, unit_cost DECIMAL(12,2), "
    "unit_price DECIMAL(12,2), updated_at TIMESTAMP",
    "product_supplier": "product_id INT, supplier_id INT, updated_at TIMESTAMP",
    "warehouse": "warehouse_id INT, city STRING, state STRING, updated_at TIMESTAMP",
    "customer": "customer_id INT, customer_name STRING, segment STRING, city STRING, updated_at TIMESTAMP",
    "sales_order": "order_id INT, customer_id INT, warehouse_id INT, order_ts TIMESTAMP, "
    "promised_ts TIMESTAMP, status STRING, updated_at TIMESTAMP",
    "order_line": "order_id INT, line_no INT, product_id INT, quantity INT, unit_price DECIMAL(12,2), "
    "discount DECIMAL(4,2), updated_at TIMESTAMP",
    # weight_kg is read as text because newer app versions send "4.2" instead of 4.2
    "shipment": "shipment_id STRING, order_id INT, carrier STRUCT<code: STRING, service: STRING>, "
    "weight_kg STRING, events ARRAY<STRUCT<event_id: STRING, type: STRING, ts: TIMESTAMP, "
    "hub: STRING, recorded_at: TIMESTAMP>>, updated_at TIMESTAMP",
}
EXPECTED_SHIPMENT_FIELDS = ["shipment_id", "order_id", "carrier", "weight_kg", "events", "updated_at"]

CITY_ALIASES = {
    "hyd": "Hyderabad", "hyderbad": "Hyderabad", "bangalore": "Bengaluru", "blr": "Bengaluru",
    "bombay": "Mumbai", "new delhi": "Delhi", "calcutta": "Kolkata", "madras": "Chennai",
}


def parse(lake: Lake, name: str, batch_id: str) -> DataFrame:
    return (
        lake.read(f"bronze.{name}").where(F.col("_batch_id") == batch_id)
        .select("payload", F.from_json("payload", SCHEMAS[name]).alias("r"))
        .select("r.*", "payload")
    )


def latest(df: DataFrame, keys: list[str]) -> DataFrame:
    window = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc())
    return df.withColumn("_rn", F.row_number().over(window)).where("_rn = 1").drop("_rn")


def issues(df: DataFrame, rule: str, key, status: str, batch_id: str, payload="payload") -> DataFrame:
    return df.select(
        F.lit(rule).alias("rule"),
        key.cast("string").alias("entity_key"),
        F.lit(status).alias("status"),
        F.col(payload).cast("string").alias("payload"),
        F.lit(batch_id).alias("last_batch_id"),
    )


def log_issues(lake: Lake, frames: list[DataFrame]):
    """One row per (rule, key), so re-reading a record never counts the same fault twice."""
    found = reduce(DataFrame.unionByName, frames).dropDuplicates(["rule", "entity_key"])
    lake.upsert(found, "quality.issues", ["rule", "entity_key"])


def load(lake: Lake, batch_id: str):
    stamp = F.lit(batch_id)

    for name, keys in {
        "supplier": ["supplier_id"],
        "supplier_link": ["upstream_id", "downstream_id"],
        "product": ["product_id"],
        "product_supplier": ["product_id", "supplier_id"],
        "warehouse": ["warehouse_id"],
        "sales_order": ["order_id"],
    }.items():
        df = latest(parse(lake, name, batch_id), keys).drop("payload").withColumn("_batch_id", stamp)
        lake.upsert(df, f"silver.{name}", keys, version="updated_at")

    log_issues(lake, [_customers(lake, batch_id), _order_lines(lake, batch_id)])
    _shipments(lake, batch_id)


def _customers(lake: Lake, batch_id: str) -> DataFrame:
    raw = latest(parse(lake, "customer", batch_id), ["customer_id"])
    aliases = F.create_map(*[F.lit(x) for pair in CITY_ALIASES.items() for x in pair])
    tidy = F.lower(F.trim("city"))
    fixed = raw.withColumn("clean_city", F.coalesce(aliases[tidy], F.initcap(tidy)))
    lake.upsert(
        fixed.withColumn("city", F.col("clean_city")).drop("clean_city", "payload")
        .withColumn("_batch_id", F.lit(batch_id)),
        "silver.customer", ["customer_id"], version="updated_at",
    )
    changed = fixed.where("city <> clean_city")
    return issues(changed, "customer_city_spelling", F.col("customer_id"), "repaired", batch_id)


def _order_lines(lake: Lake, batch_id: str) -> DataFrame:
    keys = ["order_id", "line_no"]
    raw = latest(parse(lake, "order_line", batch_id), keys)
    good = raw.where("quantity > 0").drop("payload").withColumn("_batch_id", F.lit(batch_id))
    lake.upsert(good, "silver.order_line", keys, version="updated_at")
    bad = raw.where("quantity <= 0 OR quantity IS NULL")
    return issues(bad, "order_line_quantity", F.concat_ws("|", *keys), "open", batch_id)


def _shipments(lake: Lake, batch_id: str):
    arrived = parse(lake, "shipment", batch_id)

    # Give quarantined shipments another chance: their order may have arrived by now.
    waiting = (
        lake.read("quality.issues").where("rule = 'shipment_order_missing' AND status = 'open'")
        .select("payload", F.from_json("payload", SCHEMAS["shipment"]).alias("r")).select("r.*", "payload")
    )
    waiting_ids = waiting.select("shipment_id").withColumn("was_waiting", F.lit(True))
    orders = lake.read("silver.sales_order").select("order_id", "order_ts", F.lit(True).alias("order_found"))
    checked = (
        latest(arrived.unionByName(waiting), ["shipment_id"])
        .join(waiting_ids, "shipment_id", "left")
        .join(orders, "order_id", "left")
        .localCheckpoint()  # issues are read above and written below, so fix the input here
    )
    missing = checked.where("order_found IS NULL")
    good = checked.where("order_found")

    weight = F.col("weight_kg").cast("double")
    shipments = good.select(
        "shipment_id", "order_id", F.col("carrier.code").alias("carrier_code"),
        F.when(weight > 0, weight).alias("weight_kg"),
        "updated_at", F.lit(batch_id).alias("_batch_id"),
    )
    events = good.select("shipment_id", "order_id", "order_ts", "updated_at", F.explode("events").alias("e")).select(
        "shipment_id", "order_id", "order_ts", "updated_at", "e.*", F.to_json("e").alias("payload")
    )
    # A scan cannot happen before its order; a clock that reset to 1970 can claim it did.
    clock_ok = F.col("ts") >= F.col("order_ts")
    scans = (
        events.where(clock_ok).dropDuplicates(["event_id"])
        .select("event_id", "shipment_id", "order_id", F.col("type").alias("event_type"), F.col("ts").alias("event_ts"),
                "hub", "recorded_at", "updated_at")
        .withColumn("_batch_id", F.lit(batch_id))
    )
    lake.upsert(shipments, "silver.shipment", ["shipment_id"], version="updated_at")
    lake.upsert(scans, "silver.shipment_event", ["event_id"], version="updated_at")

    repeats = events.groupBy("event_id").agg(F.count("*").alias("n"), F.first("payload").alias("payload")).where("n > 1")
    log_issues(lake, [
        issues(missing, "shipment_order_missing", F.col("shipment_id"), "open", batch_id),
        issues(good.where("was_waiting"), "shipment_order_missing", F.col("shipment_id"), "resolved", batch_id),
        issues(good.where(weight <= 0), "shipment_weight", F.col("shipment_id"), "repaired", batch_id),
        issues(events.where(~clock_ok), "event_clock_reset", F.col("event_id"), "open", batch_id),
        issues(repeats, "event_duplicate", F.col("event_id"), "repaired", batch_id),
    ])

    # Schema drift: fields we do not know about are reported, not silently dropped.
    fields = arrived.select(F.explode(F.json_object_keys("payload")).alias("field")).groupBy("field").count()
    drift = fields.where(~F.col("field").isin(EXPECTED_SHIPMENT_FIELDS)).withColumn(
        "payload", F.concat(F.lit("seen in "), F.col("count"), F.lit(" documents"))
    )
    log_issues(lake, [issues(drift, "schema_drift", F.concat(F.lit("shipment."), F.col("field")), "open", batch_id)])
