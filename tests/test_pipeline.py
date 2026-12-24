"""End-to-end tests: real databases in, gold tables out.

The simulator knows the key of every fault it planted, so these tests can demand an exact match
instead of "some rows were rejected".
"""

import os

import pytest
from pyspark.sql import functions as F

from lakehouse import config, extract, graph, pipeline, quality, simulate, sources
from lakehouse.store import Lake, spark_session

ORDERS_PER_DAY = 40


@pytest.fixture(scope="session")
def spark():
    return spark_session()


@pytest.fixture(scope="session")
def world():
    return simulate.World(orders_per_day=ORDERS_PER_DAY, n_customers=600)


def run(spark, world, root, cuts):
    os.environ["LAKE_ROOT"] = str(root)
    sources.reset()
    lake, after = Lake(spark), None
    for cut in cuts:
        sources.write(world.changes(after, cut))
        pipeline.run_batch(lake, cut.strftime("%Y-%m-%d"), simulate.iso(cut))
        after = cut
    return lake


@pytest.fixture(scope="session")
def lake(spark, world, tmp_path_factory):
    """History plus three daily batches."""
    return run(spark, world, tmp_path_factory.mktemp("incremental"), simulate.CUTS)


def rows(lake, table, *cols):
    return sorted(map(tuple, lake.read(table).select(*cols).collect()), key=str)


ORDER_FACTS = ("order_id", "line_no", "order_date_key", "warehouse_id", "status", "quantity", "revenue")
SHIP_FACTS = ("shipment_id", "carrier_code", "weight_kg", "picked_ts", "delivered_ts", "warehouse_hours",
              "linehaul_hours", "last_mile_hours", "is_late", "late_cause")


@pytest.mark.parametrize("rule", [
    "customer_city_spelling", "order_line_quantity", "event_duplicate", "event_clock_reset", "shipment_weight",
    "shipment_order_missing", "shipment_order_missing:resolved",
])
def test_every_planted_fault_is_caught_and_nothing_else(lake, world, rule):
    name, _, status = rule.partition(":")
    found = lake.read("quality.issues").where(F.col("rule") == name)
    if name == "shipment_order_missing":
        found = found.where(F.col("status") == (status or "open"))
    planted = world.ground_truth(simulate.CUTS[-1]).get(rule, set())
    assert planted, "the simulator planted none of these, so the test would prove nothing"
    assert {r.entity_key for r in found.select("entity_key").collect()} == planted


def test_schema_drift_is_reported(lake):
    drift = lake.read("quality.issues").where("rule = 'schema_drift'").select("entity_key").collect()
    assert [r[0] for r in drift] == ["shipment.app_version"]


def test_weight_survives_its_type_change(lake):
    """The new app sends weight as text. Only the planted bad weights may end up empty."""
    empty = lake.read("silver.shipment").where("weight_kg IS NULL").count()
    assert empty == lake.read("quality.issues").where("rule = 'shipment_weight'").count()


def test_scd2_history_has_no_gaps_or_overlaps(lake):
    for name in ("customer", "product"):
        dim = lake.read(f"gold.dim_{name}")
        assert dim.where("NOT is_current").count() > 0, "no history was created"
        versions = {}
        for r in dim.orderBy(f"{name}_id", "valid_from").collect():
            versions.setdefault(r[f"{name}_id"], []).append(r)
        for history in versions.values():
            for earlier, later in zip(history, history[1:], strict=False):
                assert earlier.valid_to == later.valid_from
            assert [r.is_current for r in history] == [False] * (len(history) - 1) + [True]


def test_rerunning_a_batch_changes_nothing(lake):
    tables = {"gold.fact_order_line": ORDER_FACTS, "gold.fact_shipment": SHIP_FACTS,
              "gold.dim_customer": ("customer_sk", "city", "valid_from", "valid_to", "is_current"),
              "quality.issues": ("rule", "entity_key", "status")}
    before = {t: rows(lake, t, *c) for t, c in tables.items()}
    for batch in ("2026-12-04", "2026-12-02"):  # the latest batch, then an older one out of order
        pipeline.transform(lake, batch)
    assert {t: rows(lake, t, *c) for t, c in tables.items()} == before


def test_failed_batch_does_not_move_the_watermark(spark, world, tmp_path, monkeypatch):
    run(spark, world, tmp_path, simulate.CUTS[:1])
    before = extract.read_watermarks()
    sources.write(world.changes(simulate.CUTS[0], simulate.CUTS[1]))
    monkeypatch.setattr(quality, "MAX_QUARANTINE_RATE", -1)
    with pytest.raises(quality.QualityError):
        pipeline.run_batch(Lake(spark), "2026-12-02", simulate.iso(simulate.CUTS[1]))
    assert extract.read_watermarks() == before


def test_daily_batches_equal_one_full_load(spark, world, lake, tmp_path):
    daily = {t: rows(lake, t, *c) for t, c in
             {"gold.fact_order_line": ORDER_FACTS, "gold.fact_shipment": SHIP_FACTS}.items()}
    full = run(spark, world, tmp_path, simulate.CUTS[-1:])
    assert rows(full, "gold.fact_order_line", *ORDER_FACTS) == daily["gold.fact_order_line"]
    assert rows(full, "gold.fact_shipment", *SHIP_FACTS) == daily["gold.fact_shipment"]


def test_cube_grand_total_matches_the_fact(lake):
    total = lake.read("gold.cube_delivery").where("grouping_level = 7").first()
    assert total.shipments == lake.read("gold.fact_shipment").count()


def test_hidden_supplier_is_exposed(lake):
    top = lake.read("gold.mart_supplier_risk").orderBy(F.desc("revenue_at_risk")).first()
    assert (top.supplier_id, top.sells_to_us) == (simulate.HIDDEN_SUPPLIER, False)


@pytest.mark.skipif("NEO4J_URI" not in os.environ, reason="needs Neo4j")
def test_cypher_agrees_with_python(lake):
    data = graph.graph_data(lake)
    in_neo4j, in_python = graph.risk_in_neo4j(data), graph.risk_in_python(data)
    assert in_neo4j.keys() == in_python.keys()
    for sid, (count, revenue) in in_python.items():
        assert in_neo4j[sid][0] == count
        assert in_neo4j[sid][1] == pytest.approx(revenue, abs=1)


def test_every_source_object_has_a_schema():
    from lakehouse.silver import SCHEMAS

    assert {o.name for o in config.OBJECTS} == set(SCHEMAS)
