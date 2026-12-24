"""Simulated source systems, with known faults planted on purpose.

The whole history is generated up front. `changes(after, upto)` then returns only what the
source systems would have written in that window, so the pipeline sees realistic daily increments.

`ground_truth(upto)` lists the exact key of every planted fault. The pipeline never reads it;
the tests use it to prove that each fault was caught and nothing else was flagged.
"""

import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
START = datetime(2026, 9, 1, tzinfo=UTC)
FIRST_CUT = datetime(2026, 12, 1, tzinfo=UTC)
CUTS = [FIRST_CUT + timedelta(days=d) for d in range(4)]  # history, then three daily batches

WAREHOUSES = [
    (1, "Hyderabad", "Telangana"),
    (2, "Bengaluru", "Karnataka"),
    (3, "Mumbai", "Maharashtra"),
    (4, "Delhi", "Delhi"),
    (5, "Kolkata", "West Bengal"),
]
CARRIERS = ["ALPHA", "BRAVO", "CHARLIE", "DELTA"]
CITIES = {
    "Hyderabad": ["hyd", "HYDERABAD ", "Hyderbad"],
    "Bengaluru": ["Bangalore", "blr", " bengaluru"],
    "Mumbai": ["Bombay", "MUMBAI"],
    "Delhi": ["New Delhi", "delhi "],
    "Kolkata": ["Calcutta", "kolkata"],
    "Chennai": ["Madras", "CHENNAI"],
}
CATEGORIES = {
    "Electronics": (1500, 30000),
    "Home": (300, 6000),
    "Grocery": (50, 900),
    "Apparel": (250, 4000),
}

# Two operational problems the finished dashboard should lead you to.
SLOW_WAREHOUSE, SLOW_WAREHOUSE_FROM = 3, datetime(2026, 11, 1, tzinfo=UTC)
SLOW_CARRIER = "CHARLIE"
# A tier-3 component maker nobody buys from directly, yet every electronics product needs it.
HIDDEN_SUPPLIER = 40


def iso(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class World:
    seed: int = 7
    orders_per_day: int = 220
    n_customers: int = 2000
    n_products: int = 300
    # table -> list of (key, updated_at, row); one entry per version of a row
    versions: dict = field(default_factory=dict)
    shipments: list = field(default_factory=list)
    faults: list = field(default_factory=list)  # (rule, key, visible_from)

    def __post_init__(self):
        self.rng = random.Random(self.seed)
        self._reference_data()
        self._customers()
        self._orders()

    def _add(self, table, key, updated_at, **row):
        self.versions.setdefault(table, []).append((key, updated_at, {**row, "updated_at": updated_at}))

    # ------------------------------------------------------------------ reference data
    def _reference_data(self):
        rng, t0 = self.rng, START - timedelta(days=30)
        for wid, city, state in WAREHOUSES:
            self._add("warehouse", wid, t0, warehouse_id=wid, city=city, state=state)

        # 1-24 sell to us (tier 1), 25-34 sell to them (tier 2), 35-40 sit behind those (tier 3).
        for sid in range(1, 41):
            country = rng.choice(["India", "India", "Vietnam", "China", "Germany"])
            self._add("supplier", sid, t0, supplier_id=sid, supplier_name=f"Supplier {sid:02d}", country=country)
        electronics = range(1, 7)
        links = {(up, down) for up, down in zip([25, 26, 27, 25, 26, 27], electronics, strict=True)}
        links |= {(HIDDEN_SUPPLIER, up) for up in (25, 26, 27)}
        for down in range(7, 25):
            links |= {(up, down) for up in rng.sample(range(28, 35), 2)}
        for down in range(28, 35):
            links |= {(up, down) for up in rng.sample(range(35, 40), 2)}
        for up, down in sorted(links):
            self._add("supplier_link", (up, down), t0, upstream_id=up, downstream_id=down)

        self.products = {}
        for pid in range(1, self.n_products + 1):
            category = rng.choice(list(CATEGORIES))
            low, high = CATEGORIES[category]
            price = round(rng.uniform(low, high), 2)
            row = dict(
                product_id=pid,
                product_name=f"{category} item {pid:03d}",
                category=category,
                unit_cost=round(price * rng.uniform(0.55, 0.8), 2),
                unit_price=price,
            )
            self._add("product", pid, t0, **row)
            history = [(t0, row)]
            if rng.random() < 0.15:  # price and cost change during the daily batches (SCD2)
                changed_at = FIRST_CUT + timedelta(hours=rng.uniform(1, 60))
                factor = rng.uniform(1.03, 1.15)
                row = {**row, "unit_cost": round(row["unit_cost"] * factor, 2), "unit_price": round(price * factor, 2)}
                self._add("product", pid, changed_at, **row)
                history.append((changed_at, row))
            self.products[pid] = history
            pool = electronics if category == "Electronics" else range(7, 25)
            for sid in rng.sample(pool, rng.choice([1, 2, 2, 3])):
                self._add("product_supplier", (pid, sid), t0, product_id=pid, supplier_id=sid)

    def _customers(self):
        rng, t0 = self.rng, START - timedelta(days=30)
        for cid in range(1, self.n_customers + 1):
            city = rng.choice(list(CITIES))
            row = dict(
                customer_id=cid,
                customer_name=f"Customer {cid:05d}",
                segment=rng.choice(["Consumer", "Consumer", "Small business", "Corporate"]),
                city=city,
            )
            if rng.random() < 0.08:
                row["city"] = rng.choice(CITIES[city])
                self.faults.append(("customer_city_spelling", str(cid), t0))
            self._add("customer", cid, t0, **row)
            if rng.random() < 0.05:  # the customer moves house (SCD2)
                moved_to = rng.choice([c for c in CITIES if c != city])
                moved_at = FIRST_CUT + timedelta(hours=rng.uniform(1, 70))
                self._add("customer", cid, moved_at, **{**row, "city": moved_to})

    # ------------------------------------------------------------------ orders and shipments
    def _orders(self):
        rng = self.rng
        order_id = 100000
        day = START
        while day < CUTS[-1]:
            for _ in range(int(rng.gauss(self.orders_per_day, self.orders_per_day * 0.08))):
                order_id += 1
                self._order(order_id, day + timedelta(seconds=rng.randint(0, 86399)))
            day += timedelta(days=1)
        # Shipments whose order never existed.
        for i in range(max(3, self.orders_per_day // 15)):
            sid, first_scan = f"SH-GHOST-{i:03d}", START + timedelta(hours=rng.uniform(24, 2200))
            self._shipment(sid, 900000 + i, 1, first_scan, first_scan, orphan=True)

    def _order(self, oid, ts):
        rng = self.rng
        wid = rng.randint(1, 5)
        # Sometimes the order row reaches the database a day after the parcel is first scanned.
        early_shipment = ts > FIRST_CUT - timedelta(days=1) and ts < CUTS[2] and rng.random() < 0.04
        visible = ts
        if early_shipment:
            next_cut = next(c for c in CUTS if c > ts)
            visible = next_cut + timedelta(hours=12)
        order = dict(
            order_id=oid, customer_id=rng.randint(1, self.n_customers), warehouse_id=wid,
            order_ts=ts, promised_ts=ts + timedelta(days=5),
        )
        self._add("sales_order", oid, visible, **order, status="PLACED")
        for line in range(1, rng.choice([1, 1, 2, 2, 3, 4]) + 1):
            pid = rng.randint(1, self.n_products)
            price = [r for at, r in self.products[pid] if at <= ts][-1]["unit_price"]
            quantity = rng.choice([1, 1, 1, 2, 3])
            if rng.random() < 0.002:
                quantity = -quantity
                self.faults.append(("order_line_quantity", f"{oid}|{line}", visible))
            self._add(
                "order_line", (oid, line), visible, order_id=oid, line_no=line, product_id=pid,
                quantity=quantity, unit_price=price, discount=rng.choice([0, 0, 0, 0.05, 0.1]),
            )
        if not early_shipment and rng.random() < 0.03:
            at = visible + timedelta(hours=rng.uniform(0.5, 6))
            self._add("sales_order", oid, at, **order, status="CANCELLED")
            return
        first_scan = ts + timedelta(minutes=10) if early_shipment else None
        handed, delivered = self._shipment(f"SH-{oid}", oid, wid, ts, first_scan)
        for status, at in (("SHIPPED", handed), ("DELIVERED", delivered)):
            self._add("sales_order", oid, max(at, visible + timedelta(minutes=1)), **order, status=status)
        if early_shipment and ts + timedelta(minutes=10) <= next(c for c in CUTS if c > ts):
            self.faults.append(("shipment_order_missing:resolved", f"SH-{oid}", visible))

    def _shipment(self, sid, oid, wid, ts, first_scan=None, orphan=False):
        rng = self.rng
        carrier = rng.choice(CARRIERS)
        warehouse_h = max(4, rng.gauss(28, 7))
        linehaul_h = max(10, rng.gauss(48, 11))
        last_mile_h = max(2, rng.gauss(14, 6))
        if wid == SLOW_WAREHOUSE and ts >= SLOW_WAREHOUSE_FROM:
            warehouse_h += max(0, rng.gauss(34, 10))
        if carrier == SLOW_CARRIER:
            linehaul_h += max(0, rng.gauss(20, 12))

        picked = first_scan or ts + timedelta(hours=warehouse_h * 0.6)
        handed = max(ts + timedelta(hours=warehouse_h), picked + timedelta(hours=1))
        out = handed + timedelta(hours=linehaul_h)
        delivered = out + timedelta(hours=last_mile_h)
        scans = [("PICKED", picked), ("HANDED_TO_CARRIER", handed)]
        hubs = rng.randint(1, 3)
        scans += [("IN_TRANSIT", handed + (out - handed) * (h + 1) / (hubs + 1)) for h in range(hubs)]
        scans += [("OUT_FOR_DELIVERY", out), ("DELIVERED", delivered)]

        events = []
        for n, (kind, at) in enumerate(scans):
            event = {"event_id": f"{sid}-{n}", "type": kind, "ts": iso(at), "hub": f"HUB{rng.randint(1, 12):02d}"}
            recorded = at
            if n and rng.random() < 0.02:  # scanner was offline and uploads late
                recorded = at + timedelta(hours=rng.uniform(20, 50))
            if kind == "IN_TRANSIT" and not orphan and rng.random() < 0.004:  # scanner clock reset
                event["ts"] = "1970-01-01T00:00:00Z"
                self.faults.append(("event_clock_reset", event["event_id"], recorded))
            event["recorded_at"] = iso(recorded)
            events.append((recorded, event))
            if not orphan and rng.random() < 0.01:  # scanner retried the upload
                events.append((recorded, dict(event)))
                self.faults.append(("event_duplicate", event["event_id"], recorded))

        weight = round(rng.uniform(0.2, 20), 2)
        if not orphan and rng.random() < 0.003:
            weight = -1.0
            self.faults.append(("shipment_weight", sid, picked))
        if orphan:
            self.faults.append(("shipment_order_missing", sid, picked))
        self.shipments.append(dict(shipment_id=sid, order_id=oid, carrier=carrier, weight=weight, events=events))
        return handed, delivered

    # ------------------------------------------------------------------ what the sources expose
    def changes(self, after: datetime | None, upto: datetime) -> dict[str, list[dict]]:
        """Latest version of every row written in the window (after, upto]."""
        out = {}
        for table, versions in self.versions.items():
            latest = {}
            for key, at, row in versions:
                if (after is None or at > after) and at <= upto:
                    if key not in latest or at >= latest[key]["updated_at"]:
                        latest[key] = row
            out[table] = list(latest.values())
        docs = []
        for s in self.shipments:
            seen = [(at, e) for at, e in s["events"] if at <= upto]
            if not seen or (after is not None and max(at for at, _ in seen) <= after):
                continue
            updated_at = max(at for at, _ in seen)
            doc = {
                "shipment_id": s["shipment_id"],
                "order_id": s["order_id"],
                "carrier": {"code": s["carrier"], "service": "standard"},
                "weight_kg": s["weight"],
                "events": [e for _, e in seen],
                "updated_at": iso(updated_at),
            }
            if updated_at > CUTS[1]:  # an app release changes the document shape (schema drift)
                doc["weight_kg"] = str(s["weight"])
                doc["app_version"] = "4.0"
            docs.append(doc)
        out["shipment"] = docs
        return out

    def ground_truth(self, upto: datetime) -> dict[str, set[str]]:
        out: dict[str, set[str]] = {}
        for rule, key, visible in self.faults:
            if visible <= upto:
                out.setdefault(rule, set()).add(key)
        return out
