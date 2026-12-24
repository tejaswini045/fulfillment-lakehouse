"""Command line entry point.

  lakehouse demo                         feed the sources and run four daily batches
  lakehouse step silver --batch-id ...   run one layer (what Databricks calls)
  lakehouse report                       draw docs/dashboard.png from the gold tables
"""

import argparse
import os
import shutil

from . import config, pipeline, simulate, sources
from .store import Lake, spark_session


def demo(orders_per_day: int):
    shutil.rmtree(config.lake_root(), ignore_errors=True)
    world = simulate.World(orders_per_day=orders_per_day)
    sources.reset()
    lake = Lake(spark_session())
    after = None
    for cut in simulate.CUTS:
        sources.write(world.changes(after, cut))
        pipeline.run_batch(lake, cut.strftime("%Y-%m-%d"), simulate.iso(cut))
        after = cut
    print("\nWhat the quality layer caught:")
    lake.read("quality.issues").groupBy("rule", "status").count().orderBy("rule", "status").show(truncate=False)


def main():
    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("demo")
    p.add_argument("--orders-per-day", type=int, default=220)
    p = sub.add_parser("step")
    p.add_argument("name", choices=pipeline.STEPS)
    p.add_argument("--batch-id", required=True)
    p.add_argument("--lake-root")
    sub.add_parser("report")
    args = parser.parse_args()

    if args.command == "demo":
        demo(args.orders_per_day)
    elif args.command == "step":
        if args.lake_root:
            os.environ["LAKE_ROOT"] = args.lake_root
        pipeline.STEPS[args.name](Lake(spark_session()), args.batch_id)
    else:
        from . import report

        report.draw(Lake(spark_session()))


if __name__ == "__main__":
    main()
