# Architecture

## Data flow

```
 Sources                    Ingestion                 Storage / processing                       Serving
 ───────                    ─────────                 ────────────────────                       ───────
 yfinance (once) ─┐                                   ┌─► raw-archiver ─► MinIO raw/  ─► PySpark batch ─► MinIO processed/ ─┐
 saved Parquet    ├─► replay producer ─► Kafka ───────┤                                                                      ├─► Streamlit
 synthetic sample ┘   (validate, rate)    market-events└─► Spark Structured Streaming ─► Redis (latest, series, alerts, health)┘
                                          market-events-invalid (dead letter)

 optional (make live):
 Yahoo 1-min bars ─► live feed ─► Kafka market-events-live ─► Spark Structured Streaming (2nd instance) ─► Redis DB 1 ─► Streamlit
 (~15 min delayed)   (poll 60 s)                                (own checkpoint, 30-min windows)                       (source selector)

 third source (batch only):
 SEC EDGAR companyfacts API ─► validate (company_event schema) ─► MinIO reference/company_fundamentals/ ─► PySpark batch (join)
 (annual 10-K figures)          + local Parquet cache (offline fallback)
```

SEC EDGAR fundamentals are a different provider, API and data type (annual accounting figures, not price bars). They change
once a year, so they skip Kafka (built for continuous event streams) and are loaded straight into batch storage as a reference
dataset, which the batch job joins with the price history.

An optional delayed-live path (`make live`) polls Yahoo 1-minute bars into a separate topic (`market-events-live`) consumed by a
second instance of the same streaming job, with its own checkpoint, Redis DB 1 and 30-minute windows. It is kept apart because
1-minute and daily bars are different intervals and must not share a volume baseline. The dashboard has a source selector.

The archive path and the streaming path are **independent consumers** of the same topic (separate consumer groups /
checkpoints), so raw-data retention does not depend on the lifecycle of the streaming job, and vice versa.

## Role of every technology

| Technology | Role | Why this and not something else |
|---|---|---|
| Python | all pipeline code, producers, dashboard | one language across layers |
| yfinance | one-off download of daily OHLCV, and the optional delayed 1-minute feed (no key/account) | free; the daily data is saved so runs never need the network again |
| SEC EDGAR API | annual company fundamentals (revenue, net income, assets, equity, EPS) from 10-K filings | official, free, no account; a source independent of Yahoo |
| Apache Kafka | ingestion buffer + fan-out to two independent consumers; keyed by symbol (per-symbol ordering) | decouples producers from consumers, absorbs bursts |
| MinIO + Parquet | S3-compatible data lake: immutable raw archive and versioned processed outputs | columnar, splittable, readable by Spark and pandas without Kafka |
| PySpark | batch analytics with DataFrame/window functions | distributed-ready API (runs `local[*]` here) |
| Spark Structured Streaming | micro-batch event-time processing with checkpointed state | fault-tolerant state + restart from checkpoint |
| Redis | low-latency "latest metrics" store for the dashboard | sub-ms reads without touching the lake |
| Streamlit | dashboard (reads Redis for live, MinIO for historical) | no separate frontend stack |
| Docker Compose (Colima on macOS, Docker Desktop on Windows) | reproducible single-machine deployment with health checks and volumes | |

## Components (all under `src/market_pipeline/`)

- `sources/` — `historical_source` (download, normalize, validate, persist, daily top-up, synthetic sample), `replay_source` (bars → canonical
  events, deterministic order and ids), `live_source` (polls delayed Yahoo 1-minute bars; emits only new, complete bars).
  `company_source` (SEC EDGAR companyfacts → one record per company and fiscal year from 10-K filings; latest filing wins).
- `ingestion/` — `company_loader` (validate EDGAR records, local cache, write to MinIO `reference/`), `event_validator` (JSON-Schema + finiteness checks, duplicate detector), `kafka_producer` (validate → publish or dead-letter, rate control, metrics).
- `storage/` — `raw_archiver` (Kafka→Parquet, commit-after-write), `object_store` (S3 wrapper), `redis_repository` (only module that touches Redis).
- `processing/` — `analytics` (batch Spark DataFrame functions), `batch_job`, `stream_logic` (pure, unit-tested streaming rules),
  `streaming_job` (Spark glue), `spark_session`.
- `dashboard/` — `data_access` (no UI deps, tested), `live_view`, `historical_view`, `app`.

## Analytics definitions

| Metric | Layer | Definition |
|---|---|---|
| daily return | batch | `(close_t − close_prev) / close_prev` between consecutive *observed* bars; NULL if prev ≤ 0 or missing |
| rolling volatility | batch | sample std-dev of daily returns over the last `W=20` observations; NULL until ≥ `min_periods=10` returns exist |
| max drawdown | batch | `min(close / running_max_close − 1)` |
| correlation | batch | Pearson correlation of daily returns on shared dates; NULL if < 20 overlapping observations |
| window price change | streaming | `(last_price − first_price) / first_price` within an **event-time tumbling window** (default 7 days) |
| volume anomaly | streaming | bar volume `> 3 ×` mean of the previous 20 bars of the same symbol (same interval, so intraday-pattern problems do not arise for daily bars); no decision until ≥ 10 baseline bars |
| throughput / latency | observability | `processed events / elapsed`; `visible-in-Redis time − ingestion_timestamp` |

Non-trading days and closures simply have no bar: nothing is forward-filled and no price is ever treated as 0. Invalid
(non-positive/missing) prices are excluded before any return computation. All internal times are UTC; event time (bar
time, 21:00 UTC for daily bars) is distinct from ingestion/processing time.

## Delivery semantics

- **Producer → Kafka**: `acks=all`, retries; invalid events go to the dead-letter topic, never the market topic.
- **Archiver (at-least-once)**: offsets committed only after the Parquet object is written; file names are
  `part-{session}-p{partition}-{first}-{last}.parquet`, where `session` is the archiver's start time. Within a session a retry rewrites an
  identical object; a restart or a recreated topic (offsets back at 0) gets a new session, so old files are never overwritten. A crash
  can leave the same events in two files; the batch job de-duplicates on `event_id`.
- **Batch input**: the job reads only the requested event sources (default `historical_replay`), so synthetic sample events in the
  archive never mix with real bars.
- **Streaming (state exactly-once, sink at-least-once)**: offsets and per-symbol state are checkpointed together
  (`/checkpoints` Docker volume). The micro-batch in flight at a crash is re-run from restored state and re-writes
  identical results; Redis writes are idempotent and `latest`/`metrics` never move backwards in event time. Events with an
  event time ≤ the symbol's last processed event are ignored (duplicates / late data) and counted in state.
- **Batch**: each run writes to `processed/dataset=<x>/run_id=<id>/` and only then updates `processed/_latest.json`; a failed run leaves the previous results readable.
