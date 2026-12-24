"""Connections to the two source systems, plus the writer the simulator uses to feed them."""

import functools
from pathlib import Path

import psycopg

from . import config

SCHEMA_SQL = Path(__file__).resolve().parents[2] / "sql" / "oltp" / "schema.sql"
KEYS = {o.name: o.keys for o in config.OBJECTS}


class MemoryShipments:
    """Stand-in for MongoDB when running offline (MONGO_URI=memory://)."""

    def __init__(self):
        self.docs = {}

    def clear(self):
        self.docs.clear()

    def save(self, docs):
        self.docs.update({d["shipment_id"]: d for d in docs})

    def changed(self, low, high):
        return (d for d in self.docs.values() if low < d["updated_at"] <= high)


class MongoShipments:
    def __init__(self, uri):
        import pymongo

        self.collection = pymongo.MongoClient(uri, serverSelectionTimeoutMS=10_000)["logistics"]["shipment"]

    def clear(self):
        self.collection.drop()
        self.collection.create_index("shipment_id", unique=True)
        self.collection.create_index("updated_at")

    def save(self, docs):
        from pymongo import ReplaceOne

        self.collection.bulk_write([ReplaceOne({"shipment_id": d["shipment_id"]}, d, upsert=True) for d in docs])

    def changed(self, low, high):
        return self.collection.find({"updated_at": {"$gt": low, "$lte": high}}, {"_id": 0})


@functools.lru_cache(maxsize=1)
def shipments():
    uri = config.mongo_uri()
    return MemoryShipments() if uri.startswith("memory") else MongoShipments(uri)


def reset():
    """Create empty source databases."""
    tables = [o.name for o in config.OBJECTS if o.system == "postgres"]
    with psycopg.connect(config.postgres_dsn()) as conn:
        conn.execute(SCHEMA_SQL.read_text())
        conn.execute(f"TRUNCATE {', '.join(tables)} CASCADE")
    shipments().clear()


def write(changes: dict[str, list[dict]]):
    """Upsert one window of simulated activity, parents before children."""
    with psycopg.connect(config.postgres_dsn()) as conn, conn.cursor() as cur:
        for obj in config.OBJECTS:
            rows = changes.get(obj.name)
            if obj.system != "postgres" or not rows:
                continue
            cols = list(rows[0])
            updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in KEYS[obj.name])
            cur.executemany(
                f"INSERT INTO {obj.name} ({', '.join(cols)}) "
                f"VALUES ({', '.join(f'%({c})s' for c in cols)}) "
                f"ON CONFLICT ({', '.join(KEYS[obj.name])}) DO UPDATE SET {updates}",
                rows,
            )
    if changes.get("shipment"):
        shipments().save(changes["shipment"])
