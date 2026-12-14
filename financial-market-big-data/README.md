# Financial Market Intelligence — real-time + historical Big Data platform

A locally runnable Lambda-architecture pipeline for market data:

```
yfinance / sample ─► replay producer ─► Kafka (market-events) ─┬─► raw archiver ─► MinIO raw/ (Parquet)
 (saved Parquet)                         (+ dead-letter topic)  │                        │
                                                                │                        ▼
                                                                │             PySpark batch job ─► MinIO processed/ (Parquet)
                                                                ▼                                        │
                                              Spark Structured Streaming ─► Redis DB 0 (latest metrics)  │
                                                                                   │                     │
optional, `make live`:                                                             ▼                     │
Yahoo 1-min bars ─► live feed ─► Kafka (market-events-live) ─► Spark Streaming ─► Redis DB 1 ─► Streamlit ◄┘
 (~15 min delayed)   (poll 60 s)                                (2nd instance)               (source selector)

SEC EDGAR 10-K fundamentals ─► validate ─► MinIO reference/ ─► joined by the PySpark batch job (growth, margins, P/E)
```

**Data sources:** (1) Yahoo daily bars, 5 years, 10 symbols, replayed through Kafka as a simulated stream; (2) Yahoo 1-minute
bars, delayed ~15 min, a real stream; (3) **SEC EDGAR** annual 10-K fundamentals for the 9 companies, a separate provider and
data type (set `SEC_USER_AGENT` in `.env` to your own name and e-mail, per SEC's fair-access policy).

| Layer | Technology | Role |
|---|---|---|
| Ingestion | Apache Kafka 3.8.1 (KRaft) | `market-events` (replay) and `market-events-live` (delayed Yahoo), keyed by symbol, each with a dead-letter topic |
| Batch storage | MinIO (S3) + Parquet | `raw/event_date=…` archive, `processed/dataset=…/run_id=…` analytics |
| Batch processing | PySpark 3.5.3 | daily returns, rolling volatility, max drawdown, pairwise correlation |
| Real-time processing | Spark Structured Streaming | event-time windows + volume-anomaly rule (`applyInPandasWithState`) |
| Speed storage | Redis 7.4 | latest metrics, recent series, alerts, pipeline health |
| Serving | Streamlit | live (Redis) and historical (MinIO) views, clearly labelled |

> **Data honesty:** the default streaming source is a **simulated replay of historical daily bars**. An optional
> second source polls **Yahoo Finance 1-minute bars, delayed ~15 minutes** (`make live`); it is real market data but not
> real-time, and it has no new bars outside US trading hours. Event time (`event_timestamp`) is the original bar time;
> `ingestion_timestamp` is when the pipeline received it.

Everything is free/open-source and needs **no accounts or API keys** (yfinance uses Yahoo's public endpoint; a
deterministic synthetic sample makes the project work fully offline).

## Quick start

Runs on **macOS, Windows and Linux**. Everything runs in Docker; the tasks are in `dev.py` (standard-library Python), and on
macOS/Linux `make <target>` is a shortcut for `python dev.py <target>`. Give Docker at least 4 CPUs and 8–10 GB of memory.

**macOS**: `brew install colima docker docker-compose python@3.11` and `colima start --cpu 4 --memory 10 --disk 40`. Add
`"cliPluginsExtraDirs": ["/opt/homebrew/lib/docker/cli-plugins"]` to `~/.docker/config.json` so `docker compose` works.
Docker Desktop for Mac works too.

**Windows 10/11**: install Docker Desktop (WSL 2 backend) and Python 3.11 from python.org, then use PowerShell:

```powershell
py -3.11 dev.py setup
py -3.11 dev.py data
py -3.11 dev.py up
py dev.py replay
py dev.py batch
start http://localhost:8501
```

Every `make X` below is `py dev.py X` on Windows (`py dev.py help` lists them; replay rate: `py dev.py replay --rate 2000`).
Details: [docs/deployment.md](docs/deployment.md#windows-1011).

**macOS / Linux**:

```bash
make setup      # venv + deps + .env with random MinIO credentials
make data       # synthetic sample + real 5-year prices + SEC EDGAR fundamentals (offline fallback)
make up         # build + start everything; the pipeline then runs by itself (see below)
open http://localhost:8501      # dashboard   (MinIO console: http://localhost:9001)
```

**After `up` nothing else is needed.** The ops worker's autopilot loads the SEC company financials, streams the saved
history through Kafka (resetting the live results first), adds each new trading day from Yahoo (checked every 6 hours)
and runs the Spark batch job whenever new data has arrived.
The dashboard's left panel shows what it is doing; the only choice left to the user is the delayed Yahoo feed (a toggle).
Manual controls (replay at a chosen speed, recompute, reload SEC) sit in a collapsed section of the panel, and `make replay`,
`make batch`, `make company` still work. Set `AUTOPILOT=0` to switch the automation off; see
[docs/deployment.md](docs/deployment.md#operating-the-pipeline-from-the-dashboard).

Offline demo: `make replay-sample` replays the synthetic dataset (no network needed after the first image build).

Delayed market data: `make live` (or the toggle in the dashboard) switches on the Yahoo 1-minute feed, processed by a second streaming instance (own Kafka topic
`market-events-live`, own checkpoint, Redis DB 1, 30-minute windows). On start-up it backfills the last 120 bars per
symbol so there is data even when the market is closed. Pick the source in the dashboard sidebar; `make live-stop` stops it.

Shutdown: `make down` (data kept). Full wipe: `make reset`. Details, health checks, recovery and troubleshooting:
[docs/deployment.md](docs/deployment.md). Architecture: [docs/architecture.md](docs/architecture.md). Schemas:
[docs/data_dictionary.md](docs/data_dictionary.md). Measured results: [docs/experiments.md](docs/experiments.md).
Known limitations: [docs/limitations.md](docs/limitations.md).

## Tests

| Command | What runs |
|---|---|
| `make test` / `py dev.py test` | host: unit tests + integration tests that need Kafka/MinIO/Redis (skipped if they are down) |
| `make test-spark` | in the Spark image: batch-analytics correctness vs independently computed values, streaming integration (kill/restart) |
| `make acceptance` | end-to-end sequence (§9.3) in a clean isolated stack; stop the main stack first (`make down`) |

## Repository map

`src/market_pipeline/` — importable pipeline code (`sources`, `ingestion`, `storage`, `processing`, `dashboard`, `common`,
`config`); `scripts/` — thin CLIs; `schemas/` — JSON Schemas; `docker/` — images; `docs/`, `reports/experiments/` — documentation
and measured results.

## Deviations from the plan (and why)

See the end of [docs/limitations.md](docs/limitations.md#deviations-from-the-plan).
