"""Runs one batch through every layer, in order, and commits only if all checks pass."""

import time

from . import bronze, extract, gold, graph, quality, silver
from .store import Lake

# The same steps are separate Databricks tasks in databricks/databricks.yml.
STEPS = {
    "bronze": lambda lake, batch: bronze.load(lake, batch),
    "silver": lambda lake, batch: (silver.load(lake, batch), quality.check_silver(lake, batch)),
    "gold": lambda lake, batch: (
        gold.load_dimensions(lake), gold.load_facts(lake, batch), quality.check_gold(lake, batch),
    ),
    "marts": lambda lake, batch: (gold.build_marts(lake), graph.build(lake)),
}


def run_batch(lake: Lake, batch_id: str, high: str):
    counts = extract.extract(batch_id, high)
    print(f"[{batch_id}] extracted {sum(counts.values()):,} records up to {high}", flush=True)
    transform(lake, batch_id)
    extract.commit_watermarks(high)


def transform(lake: Lake, batch_id: str):
    for name, step in STEPS.items():
        started = time.time()
        step(lake, batch_id)
        print(f"[{batch_id}] {name:<6} ok  {time.time() - started:5.1f}s", flush=True)
