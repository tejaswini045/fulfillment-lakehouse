"""Which supplier's failure would cost the most sales, counting suppliers we never buy from?

A product is lost when *every* supplier it can be bought from is the failed supplier or depends
on it, at any depth. That is a walk of unknown length through a network, which is awkward in SQL
and natural in a graph database.
"""

import os

from pyspark.sql import functions as F

from .store import Lake

LOAD = [
    "MATCH (n) WHERE n:Supplier OR n:Product DETACH DELETE n",
    "CREATE CONSTRAINT supplier_id IF NOT EXISTS FOR (s:Supplier) REQUIRE s.id IS UNIQUE",
    "CREATE CONSTRAINT product_id IF NOT EXISTS FOR (p:Product) REQUIRE p.id IS UNIQUE",
    "UNWIND $suppliers AS r CREATE (:Supplier {id: r.id})",
    "UNWIND $products AS r CREATE (:Product {id: r.id, revenue: r.revenue})",
    "UNWIND $feeds AS r MATCH (a:Supplier {id: r[0]}), (b:Supplier {id: r[1]}) CREATE (a)-[:FEEDS]->(b)",
    "UNWIND $sells AS r MATCH (s:Supplier {id: r[1]}), (p:Product {id: r[0]}) CREATE (s)-[:SELLS]->(p)",
]

# FEEDS*0.. includes the failed supplier itself, then everyone downstream of it.
RISK = """
MATCH (failed:Supplier)-[:FEEDS*0..5]->(hit:Supplier)
WITH failed, collect(DISTINCT hit) AS hits
MATCH (p:Product)<-[:SELLS]-(s:Supplier)
WITH failed, hits, p, collect(s) AS sellers
WHERE all(s IN sellers WHERE s IN hits)
RETURN failed.id AS supplier_id, count(p) AS products_lost, sum(p.revenue) AS revenue_at_risk
"""


def risk_in_neo4j(data: dict) -> dict[int, tuple[int, float]]:
    from neo4j import GraphDatabase

    auth = (os.environ.get("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"])
    with GraphDatabase.driver(os.environ["NEO4J_URI"], auth=auth) as driver:
        for statement in LOAD:
            driver.execute_query(statement, data)
        records = driver.execute_query(RISK).records
    return {r["supplier_id"]: (r["products_lost"], round(r["revenue_at_risk"], 2)) for r in records}


def risk_in_python(data: dict) -> dict[int, tuple[int, float]]:
    """Same answer without a database. Tests compare the two."""
    feeds, sellers = {}, {}
    for up, down in data["feeds"]:
        feeds.setdefault(up, []).append(down)
    for product, supplier in data["sells"]:
        sellers.setdefault(product, set()).add(supplier)
    out = {}
    for failed in (s["id"] for s in data["suppliers"]):
        hit, queue = {failed}, [failed]
        while queue:
            for down in feeds.get(queue.pop(), []):
                if down not in hit:
                    hit.add(down)
                    queue.append(down)
        lost = [p["revenue"] for p in data["products"] if sellers.get(p["id"]) and sellers[p["id"]] <= hit]
        if lost:
            out[failed] = (len(lost), round(sum(lost), 2))
    return out


def graph_data(lake: Lake) -> dict:
    revenue = lake.read("gold.fact_order_line").where("status <> 'CANCELLED'").groupBy("product_id").agg(
        F.sum("revenue").cast("double").alias("revenue")
    )
    products = lake.read("silver.product").select("product_id").join(revenue, "product_id", "left").fillna(0.0)
    return {
        "suppliers": [{"id": r[0]} for r in lake.read("silver.supplier").select("supplier_id").collect()],
        "products": [{"id": r[0], "revenue": r[1]} for r in products.collect()],
        "feeds": [list(r) for r in lake.read("silver.supplier_link").select("upstream_id", "downstream_id").collect()],
        "sells": [list(r) for r in lake.read("silver.product_supplier").select("product_id", "supplier_id").collect()],
    }


def build(lake: Lake):
    data = graph_data(lake)
    risk = risk_in_neo4j(data) if os.environ.get("NEO4J_URI") else risk_in_python(data)
    total = sum(p["revenue"] for p in data["products"])
    direct = {s for _, s in data["sells"]}
    rows = [(sid, sid in direct, n, float(rev), round(rev / total, 4)) for sid, (n, rev) in risk.items()]
    df = lake.spark.createDataFrame(
        rows, "supplier_id INT, sells_to_us BOOLEAN, products_lost INT, revenue_at_risk DOUBLE, share_of_revenue DOUBLE"
    )
    names = lake.read("silver.supplier").select("supplier_id", "supplier_name", "country")
    lake.overwrite(names.join(df, "supplier_id"), "gold.mart_supplier_risk")
