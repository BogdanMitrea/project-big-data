"""Refined architecture diagram for Deliverable 2 -> refined_architecture.png"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

BLUE, ORANGE, GRAY, INK, MUTED = "#2a78d6", "#eb6834", "#8a8a85", "#1b1f2a", "#4a4a48"
fig, ax = plt.subplots(figsize=(16, 8.2))
ax.set_xlim(0, 16); ax.set_ylim(0, 8.2); ax.axis("off")


def box(x, y, w, h, title, lines=(), c=GRAY, dashed=False, fill="white"):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.1", fc=fill,
                                ec=c, lw=1.8, ls="--" if dashed else "-"))
    ax.text(x + 0.15, y + h - 0.2, title, fontsize=12, fontweight="bold", color=INK, va="top")
    ax.text(x + 0.15, y + h - 0.6, "\n".join(lines), fontsize=9.6, color=MUTED, va="top", linespacing=1.4)


def arrow(a, b, c=GRAY, rad=0.0, ls="-"):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=13, lw=1.7, color=c, ls=ls,
                                 connectionstyle=f"arc3,rad={rad}"))


for x, t in ((0.1, "SOURCES"), (3.1, "INGESTION"), (6.85, "PROCESSING"), (10.55, "STORAGE"), (13.8, "SERVING")):
    ax.text(x, 7.95, t, fontsize=11.5, color="#666", fontweight="bold")

# sources
box(0.1, 6.15, 2.65, 1.55, "Yahoo daily bars", ["yfinance, saved once", "10 symbols x 5 years", "saved as Parquet"])
box(0.1, 4.4, 2.65, 1.5, "Synthetic sample", ["seeded, deterministic", "offline demo / tests"])
box(0.1, 2.55, 2.65, 1.6, "Yahoo 1-min bars", ["~15 min delay, polled 60 s", "optional live path"], dashed=True)
box(0.1, 0.75, 2.65, 1.5, "SEC EDGAR", ["company fundamentals", "optional extension"], dashed=True)

# ingestion
box(3.1, 5.1, 3.3, 2.6, "Producers (Python)", ["replay producer: event-time order,", "  configurable rate, stable event_id", "live feed: only new, complete bars", "validate JSON Schema + values", "invalid -> dead-letter topic"])
box(3.1, 0.75, 3.3, 4.0, "Apache Kafka 3.8.1", ["KRaft mode, single broker", "key = symbol (per-symbol order)", "", "market-events          3 partitions", "market-events-invalid  dead letter", "market-events-live     3 partitions", "market-events-live-invalid", "", "retention 7 days"])

# processing
box(6.85, 6.05, 3.3, 1.65, "Raw archiver", ["consumer group, Parquet", "commit offsets after write", "(at-least-once)"], c=BLUE)
box(6.85, 3.95, 3.3, 1.85, "PySpark batch job", ["dedupe on event_id", "returns, rolling volatility,", "max drawdown, correlations"], c=BLUE)
box(6.85, 2.05, 3.3, 1.65, "Structured Streaming #1", ["replay stream, 7-day windows", "per-symbol state and baseline"], c=ORANGE)
box(6.85, 0.15, 3.3, 1.65, "Structured Streaming #2", ["delayed live stream, 30-min", "windows, own checkpoint"], c=ORANGE, dashed=True)

# storage
box(10.55, 4.6, 2.9, 3.1, "MinIO data lake", ["raw/event_date=YYYY-MM-DD/", "processed/dataset=<name>/", "    run_id=<id>/", "processed/_latest.json", "(written last: atomic switch)"], c=BLUE)
box(10.55, 2.05, 2.75, 2.25, "Redis 7.4", ["DB 0: replay results", "DB 1: delayed-live results", "latest, series, alerts,", "pipeline health"], c=ORANGE)
box(10.55, 0.15, 2.75, 1.65, "Checkpoints", ["Docker volume, one folder", "per streaming instance:", "Kafka offsets + state"], c=GRAY)

# serving
box(13.8, 2.05, 2.15, 5.65, "Streamlit", ["Live tab (Redis)", "  source selector", "  metrics, charts,", "  anomaly alerts,", "  freshness", "", "Historical tab", "(processed Parquet)", "  performance,", "  volatility, drawdown,", "  correlation"])

# arrows: sources -> producers -> kafka
arrow((2.75, 6.9), (3.1, 6.6)); arrow((2.75, 5.1), (3.1, 5.6)); arrow((2.75, 3.35), (3.1, 5.3), rad=-0.15, ls="--")
arrow((2.75, 1.5), (3.1, 1.5), ls="--")
arrow((4.75, 5.1), (4.75, 4.75))
# kafka -> consumers
arrow((6.4, 4.0), (6.85, 6.4), BLUE, rad=-0.3)
arrow((6.4, 3.0), (6.85, 2.85), ORANGE)
arrow((6.4, 1.3), (6.85, 1.0), ORANGE, ls="--")
# batch
arrow((10.15, 6.85), (10.55, 6.85), BLUE)
arrow((10.55, 5.0), (10.15, 4.95), BLUE); arrow((10.15, 4.4), (10.55, 4.75), BLUE)
# streaming -> redis, checkpoints
arrow((10.15, 2.85), (10.55, 3.0), ORANGE); arrow((10.15, 1.55), (10.55, 2.3), ORANGE, ls="--")
arrow((10.15, 0.55), (10.55, 0.55), GRAY, ls="--")
# serving
arrow((13.45, 6.0), (13.8, 6.0), BLUE); arrow((13.3, 3.2), (13.8, 3.2), ORANGE)

ax.text(0.1, -0.2, "Blue = batch path    Orange = speed path    Dashed = optional    "
        "Every consumer is independent: the archive does not depend on the streaming jobs and vice versa.",
        fontsize=11, color="#555")
fig.savefig("refined_architecture.png", dpi=170, bbox_inches="tight", facecolor="white")
