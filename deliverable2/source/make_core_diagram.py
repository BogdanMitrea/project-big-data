"""Core-scope architecture diagram for Deliverable 2 (compact, portrait-friendly) -> core_architecture.png"""
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

SRC = ("#eef3f8", "#9fb3c8")
BATCH = ("#dbe9fb", "#2a78d6")
STREAM = ("#fdeee2", "#eb6834")
BAD = ("#fbe5e4", "#d0605e")
SERVE = ("#e2f2e8", "#3c9a63")
INK, LINE, MUTED = "#1b1f2a", "#5f6f80", "#4a5a6a"

fig, ax = plt.subplots(figsize=(10.4, 4.9))
ax.set_xlim(0, 13.8); ax.set_ylim(-0.05, 5.95); ax.axis("off")
W, H = 4.1, 0.9
X = {"L": 0.15, "M": 4.85, "R": 9.55}
Y = {1: 5.0, 2: 3.75, 3: 2.5, 4: 1.25, 5: 0.0}


def node(col, row, title, sub, style, w=W):
    x, y = X[col], Y[row]
    ax.add_patch(FancyBboxPatch((x, y), w, H, boxstyle="round,pad=0.02,rounding_size=0.18",
                                fc=style[0], ec=style[1], lw=1.6))
    ax.text(x + w / 2, y + H * 0.67, title, ha="center", va="center", fontsize=11, fontweight="bold", color=INK)
    ax.text(x + w / 2, y + H * 0.27, sub, ha="center", va="center", fontsize=9.4, color=MUTED)


def edge(a, b, label="", color=LINE, ls="-", rad=0.0, lx=0.0, ly=0.0):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=13, lw=1.6, color=color, ls=ls,
                                 connectionstyle=f"arc3,rad={rad}", shrinkA=2, shrinkB=2))
    if label:
        ax.text((a[0] + b[0]) / 2 + lx, (a[1] + b[1]) / 2 + ly, label, fontsize=9.5, color=MUTED, ha="center",
                bbox=dict(fc="white", ec="none", pad=0.6))


GREY = ("#f3f3f1", "#8a8a85")
node("L", 1, "Yahoo Finance download", "yfinance, run once, validated", SRC)
node("L", 2, "Local Parquet snapshot", "5 years, daily OHLCV, 10 symbols", SRC)
node("M", 1, "Replay producer (Python)", "validated JSON, set rate", STREAM)
node("M", 2, "Kafka: market-events", "key = symbol, 3 partitions", STREAM)
node("R", 2, "Dead letter", "market-events-invalid", BAD)
node("L", 3, "MinIO raw/", "Parquet by event date", BATCH)
node("M", 3, "Raw archiver", "commits offsets after each write", BATCH)
node("R", 3, "Spark Structured Streaming", "event-time windows, anomalies", STREAM)
node("L", 4, "PySpark batch job", "dedupe, returns, risk, correlation", BATCH)
node("M", 4, "Checkpoints", "Kafka offsets + per-symbol state", GREY)
node("R", 4, "Redis", "latest metrics, alerts, health", STREAM)
node("L", 5, "MinIO processed/", "versioned runs + _latest.json", BATCH)
node("M", 5, "Streamlit dashboard", "historical tab + live tab", SERVE)

cx = {k: v + W / 2 for k, v in X.items()}
top = lambda r: Y[r] + H
bot = lambda r: Y[r]
mid = lambda r: Y[r] + H / 2
edge((cx["L"], bot(1)), (cx["L"], top(2)))
edge((X["L"] + W, mid(2)), (X["M"], mid(1)), "read bars", ly=0.0)
edge((cx["M"], bot(1)), (cx["M"], top(2)))
edge((X["M"] + W, mid(1)), (cx["R"], top(2)), "invalid", color=BAD[1], lx=0.3, ly=0.15)
edge((cx["M"], bot(2)), (cx["M"], top(3)))
edge((X["M"] + W, Y[2] + 0.2), (cx["R"], top(3)), color=STREAM[1])
edge((X["M"], mid(3)), (X["L"] + W, mid(3)), "archive", color=BATCH[1], ly=0.2)
edge((cx["L"], bot(3)), (cx["L"], top(4)), color=BATCH[1])
edge((cx["L"], bot(4)), (cx["L"], top(5)), color=BATCH[1])
edge((cx["R"], bot(3)), (cx["R"], top(4)), color=STREAM[1])
edge((X["R"], Y[3] + 0.15), (X["M"] + W, mid(4)), color="#8a8a85", ls="--")
edge((X["L"] + W, mid(5)), (X["M"], mid(5)), color=BATCH[1])
edge((cx["R"], bot(4)), (X["M"] + W, mid(5)), color=STREAM[1], rad=-0.2)
fig.savefig("core_architecture.png", dpi=180, bbox_inches="tight", facecolor="white")
