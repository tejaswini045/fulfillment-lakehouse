"""Draws docs/dashboard.png from the gold tables."""

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.dates import DateFormatter
from matplotlib.ticker import PercentFormatter
from pyspark.sql import functions as F

from .store import Lake

INK, MUTED, GRID, BLUE, ORANGE, QUIET = "#191919", "#666666", "#e7e7e7", "#257de0", "#f47230", "#c2c2c2"


def _style(ax, title, subtitle, grid):
    ax.set_title(title, loc="left", fontsize=13, fontweight="bold", color=INK, pad=26)
    ax.text(0, 1.03, subtitle, transform=ax.transAxes, fontsize=9.5, color=MUTED)
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color(QUIET)
    ax.tick_params(colors=MUTED, length=0, labelsize=9.5)
    ax.grid(axis=grid, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def draw(lake: Lake, path: str = "docs/dashboard.png"):
    ship = lake.read("gold.fact_shipment")
    where = lake.read("gold.dim_warehouse").select("warehouse_id", F.col("city").alias("warehouse"))
    # Recent weeks hold only the fastest parcels, so keep weeks that are at least 95% delivered.
    weekly = (
        ship.join(where, "warehouse_id")
        .groupBy(F.to_date(F.date_trunc("week", "order_ts")).alias("week"),
                 F.when(F.col("warehouse") == "Mumbai", "Mumbai").otherwise("Other four warehouses").alias("site"))
        .agg(F.avg(F.col("is_late").cast("int")).alias("rate"), (F.count("delivered_ts") / F.count("*")).alias("done"))
        .where("done >= 0.95").orderBy("week").toPandas()
    )
    cube = lake.read("gold.cube_delivery")
    total = cube.where("grouping_level = 7").first()
    carriers = cube.where("grouping_level = 6").orderBy("late_rate").toPandas()
    risk = lake.read("gold.mart_supplier_risk").orderBy(F.desc("revenue_at_risk")).limit(7).toPandas()[::-1]
    revenue = lake.read("gold.fact_order_line").where("status <> 'CANCELLED'").agg(F.sum("revenue")).first()[0]
    issues = lake.read("quality.issues").where("rule <> 'schema_drift'").count()

    plt.rcParams["font.family"] = "DejaVu Sans"
    fig = plt.figure(figsize=(14, 9.6), dpi=130, facecolor="white")
    grid = fig.add_gridspec(2, 2, top=0.74, bottom=0.07, left=0.06, right=0.97, hspace=0.62, wspace=0.24)
    fig.text(0.06, 0.945, "Why are orders late, and which supplier could stop us selling?",
             fontsize=18, fontweight="bold", color=INK)
    fig.text(0.06, 0.917, "Simulated data, drawn from the gold tables", fontsize=10.5, color=MUTED)
    tiles = [(f"{total.shipments:,}", "shipments tracked"), (f"{total.late_rate:.1%}", "of deliveries late"),
             (f"₹{float(revenue) / 1e7:.1f} crore", "sales"), (f"{issues:,}", "data faults caught")]
    for i, (value, label) in enumerate(tiles):
        fig.text(0.06 + i * 0.235, 0.855, value, fontsize=21, fontweight="bold", color=INK)
        fig.text(0.06 + i * 0.235, 0.832, label, fontsize=10.5, color=MUTED)

    ax = fig.add_subplot(grid[0, :])
    for site, color in (("Other four warehouses", BLUE), ("Mumbai", ORANGE)):
        d = weekly[weekly.site == site]
        ax.plot(d.week, d.rate, color=color, linewidth=2)
        ax.plot(d.week.iloc[-1], d.rate.iloc[-1], "o", color=color, markersize=8)
        ax.annotate(site, (d.week.iloc[-1], d.rate.iloc[-1]), xytext=(-10, 14), textcoords="offset points",
                    ha="right", fontsize=10, color=INK)
    ax.set_ylim(0, 1)
    ax.xaxis.set_major_formatter(DateFormatter("%d %b"))
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    _style(ax, "Mumbai's late deliveries jumped in November", "Share of deliveries that were late, by order week", "y")

    ax = fig.add_subplot(grid[1, 0])
    colors = [ORANGE if r == carriers.late_rate.max() else BLUE for r in carriers.late_rate]
    bars = ax.barh(carriers.carrier_code.str.title(), carriers.late_rate.astype(float), color=colors, height=0.55)
    ax.bar_label(bars, labels=[f"{r:.1%}" for r in carriers.late_rate], padding=6, fontsize=10, color=INK)
    ax.set_xlim(0, float(carriers.late_rate.max()) * 1.18)
    ax.xaxis.set_major_formatter(PercentFormatter(1, decimals=0))
    _style(ax, "One carrier is late far more often", "Share of deliveries that were late, by carrier", "x")

    ax = fig.add_subplot(grid[1, 1])
    colors = [BLUE if s else ORANGE for s in risk.sells_to_us]
    bars = ax.barh(risk.supplier_name, risk.share_of_revenue, color=colors, height=0.6)
    ax.bar_label(bars, labels=[f"{r:.0%}" for r in risk.share_of_revenue], padding=6, fontsize=10, color=INK)
    ax.set_xlim(0, float(risk.share_of_revenue.max()) * 1.15)
    ax.xaxis.set_major_formatter(PercentFormatter(1, decimals=0))
    note = "none sells to us directly" if not risk.sells_to_us.any() else "orange: does not sell to us directly"
    _style(ax, "The biggest risk is a supplier we never pay", f"Share of sales lost if this supplier fails ({note})", "x")

    fig.savefig(path)
    print(f"wrote {path}")
