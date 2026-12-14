# Deployment, operation and troubleshooting

Target: a single machine running **macOS** (Apple Silicon or Intel), **Windows 10/11** or **Linux**. All services run in
Linux containers (multi-arch images, so arm64 and x86-64 both work). Spark runs as **containerized jobs** (image
`market-spark:1.0`); host Python (3.10–3.12, 3.11 recommended) is only used for tests and tools.

All tasks are implemented in `dev.py` (standard library only), so they work the same on every OS:
`python dev.py <target>`; `python dev.py help` lists them. On macOS/Linux, `make <target>` is a shortcut for the same thing.
In this document `make X` and `python dev.py X` are interchangeable. Replay rate: `make replay RATE=2000` or
`python dev.py replay --rate 2000`.

## Install prerequisites

### macOS
```bash
brew install colima docker docker-compose python@3.11
mkdir -p ~/.docker   # add to ~/.docker/config.json:  {"cliPluginsExtraDirs": ["/opt/homebrew/lib/docker/cli-plugins"]}
colima start --cpu 4 --memory 10 --disk 40
make setup && make data
```
Docker Desktop for Mac works too, instead of Colima; give it at least 4 CPUs and 8–10 GB of memory.

### Windows 10/11
1. Install **Docker Desktop** (WSL 2 backend, the default) and start it. Under Settings → Resources, give it at least 4 CPUs
   and 8–10 GB of memory. With the WSL 2 backend the limit is set in `%UserProfile%\.wslconfig` (`[wsl2]` → `memory=10GB`,
   `processors=4`), followed by `wsl --shutdown`.
2. Install **Python 3.11** from python.org (tick "Add python.exe to PATH"), plus **Git for Windows**.
3. Clone the repository (the `.gitattributes` file keeps LF line endings even with `core.autocrlf=true`). Then, in PowerShell:
```powershell
cd financial-market-big-data
py -3.11 dev.py setup
py -3.11 dev.py data
py -3.11 dev.py up
```
After `setup`, the commands can be run with any Python 3 (`py dev.py …`); `dev.py` uses `.venv\Scripts\python.exe` itself.
`make` is not needed. (Using WSL 2 instead also works: in an Ubuntu shell, follow the Linux steps with Docker Desktop's
WSL integration enabled, and keep the repository in the Linux filesystem, not under `/mnt/c`.)

### Linux
Install Docker Engine with the Compose plugin and Python 3.11 (`python3.11-venv`), then `make setup && make data`.

`setup` creates `.env` with random MinIO credentials (never committed; see `.env.example` for all variables).

## What Colima runs on macOS (the `limactl` processes)
Docker containers need a Linux kernel, so Colima starts a small Linux VM with Lima, and all containers run inside it. While it
is up you will see `limactl hostagent` (manages the VM, forwards ports such as 8501/9094/9000/6379 to `localhost`, shares your
home folder for bind mounts like `./data`), `limactl usernet` (the VM's network/internet access) and an `ssh … [mux]` control
connection. The `docker` CLI on macOS only talks to the engine inside the VM. Nothing is registered to start at login:
run `colima start` before working and `make down && colima stop` to free the CPU/RAM. (`brew services start colima` would
make it start at login; we do not do that.)

## Startup order and health checks
`make up` builds the two images once (`make images`) and starts everything; Compose enforces the order:

1. `kafka`, `minio` (+ default bucket), `redis` — each has a health check.
2. `topics-init` (one-shot: creates `market-events` and `market-events-invalid`) after Kafka is healthy.
3. `raw-archiver` (after topics + MinIO), `streaming-job` and `streaming-live` (after topics + Redis), `ops-worker` (after topics + Redis), `batch-worker` (after MinIO + Redis), `dashboard` (after Redis + MinIO).

| Service | Check |
|---|---|
| Kafka | `docker compose ps` (healthy) — broker-api-versions probe |
| MinIO | `curl localhost:9000/minio/health/ready`; console http://localhost:9001 (credentials from `.env`) |
| Redis | `docker compose exec redis redis-cli ping` |
| streaming-job | `docker compose ps` (healthy = heartbeat < 20 s old); `redis-cli HGETALL pipeline:health` |
| raw-archiver | `docker compose logs --tail 5 raw-archiver` shows `archive flush` lines; `restart: unless-stopped` |
| dashboard | `curl localhost:8501/_stcore/health` → `ok`, http://localhost:8501 |

## End-to-end workflow
```bash
make up
# open http://localhost:8501 — the autopilot loads company data, replays the history and runs the batch job
```
Without the autopilot (`AUTOPILOT=0 make up`) run the steps yourself:
```bash
make company           # SEC EDGAR fundamentals into MinIO reference/
make replay            # or: RATE=2000 make replay     (replay-sample for the offline dataset)
make batch             # after the archiver has flushed (~5 s after replay ends)
```
Ports used on the host: 9094 (Kafka), 9000/9001 (MinIO), 6379 (Redis), 8501 (dashboard).

## Operating the pipeline from the dashboard
The pipeline runs itself. The ops worker contains an autopilot (`src/market_pipeline/control/autopilot.py`) that checks
the system every 5 s and submits the same jobs as the manual controls:

| Condition | Automatic job | Runs in |
|---|---|---|
| no company financials in MinIO `reference/` | load SEC EDGAR fundamentals (local copy if offline) | `ops-worker` |
| replay stream has no live results (fresh start, or Redis expired them after 24 h) and its streaming job is up | reset the stream, then replay the saved history at 1,000 events/s (sample dataset if the real one is missing) | `ops-worker` + `streaming-job` |
| the real daily history is saved and was not checked in the last 6 hours (and no replay is running) | daily top-up: fetch the trading days that closed since the last saved bar, append them to `data/input/historical_daily.parquet` and publish only those bars to `market-events` | `ops-worker` |
| a replay, a top-up that added bars or a company load finished since the last batch run (after 10 s for the archiver to flush), or no batch results exist | Spark batch job | `batch-worker` |

Failed attempts are retried at most every 10 minutes.

The daily top-up keeps the batch layer current without downloading everything again. A bar counts only once it is
final (from 22:00 UTC on its trading day). It re-fetches the last 10 saved days as well: Yahoo's prices are adjusted
for splits and dividends as of the download day, so if those days no longer match the saved closes (more than 1%
apart), that symbol's whole history is downloaded again and republished. The batch job keeps the newest copy of each
event, so the new price scale replaces the old one and returns never jump across a split. The file is replaced
atomically, and only after the bars were published, so a failed top-up simply retries the same days. The left panel of the dashboard shows the state of each job.
The dashboard only writes requests to Redis (`control:*` keys, see `src/market_pipeline/control/jobs.py`); the workers
run them and report progress back.

Left to the user:

| Panel control | Runs in | Same as |
|---|---|---|
| **Yahoo 1-minute feed** toggle | `ops-worker` publishes to `market-events-live`; `streaming-live` processes it into Redis DB 1 | `make live` / `make live-stop` |
| Manual controls · **Replay from scratch** (dataset, speed) / Stop | resets the stream, then replays | `make clean-streaming` + `make replay` |
| Manual controls · **Recompute** | `batch-worker` | `make batch` |
| Manual controls · **Reload SEC** | `ops-worker` | `make company` |

`AUTOPILOT=0 make up` switches the automation off (the acceptance test and `make experiments` do this so they control
every step). The status bar at the top of the page shows Kafka, Redis, MinIO, both streaming instances and both workers.
When a batch run finishes, the History and Company financials tabs switch to it automatically.

## Delayed live feed (optional)
The Yahoo feed polls 1-minute bars every 60 s (yfinance, no account; data is delayed ~15 min) and publishes new, complete
bars to `market-events-live`. `streaming-live` is the same streaming job with `MARKET_TOPIC=market-events-live`,
`REDIS_DB=1`, `STREAM_WINDOW_SECONDS=1800` and its own checkpoint (`/checkpoints/streaming-live`).

They are kept separate from the replay because 1-minute and daily bars are different intervals: mixing them would corrupt the
volume baseline. Health: `docker compose ps` (streaming-live healthy) and `docker compose logs --tail 5 ops-worker`.
Knobs: `LIVE_POLL_SECONDS`, `LIVE_BACKFILL_BARS`, `LIVE_MARKET_TOPIC`, `LIVE_REDIS_DB`.

## Shutdown and persistence
`make down` stops containers and **keeps** the named volumes (`kafka-data`, `minio-data`, `redis-data`, `spark-checkpoints`).
`make reset` deletes everything. Data survives ordinary restarts and container re-creation: verified for the raw archive, Redis and the streaming checkpoints after `down`/`up`, and for Kafka messages after `docker compose up -d --force-recreate kafka`. (Until 2026-10-29 Kafka wrote to the image default `/tmp/kafka-logs` instead of the volume, so topic contents were lost whenever the Kafka container was recreated; `KAFKA_LOG_DIRS` now points at the volume.)

## Recovery procedures
- **Streaming job crashed / was killed**: `docker compose --profile app up -d streaming-job` — it resumes from `/checkpoints/streaming` (Kafka offsets + per-symbol state). Measured recovery: see [experiments.md](experiments.md).
- **Reprocess everything from Kafka** (e.g. after changing window/anomaly settings): `make clean-streaming` (wipes the checkpoint; Kafka retention is 7 days). Do not change the state-partition count (4) of an existing checkpoint.
- **Archiver crashed**: it restarts automatically and resumes from its committed offsets; possible duplicates are removed by the batch job.
- **Batch job failed**: rerun `make batch`; the previous `_latest.json` run stays valid until a new run completes.
- **Redis flushed**: restart the streaming job after `make clean-streaming` to repopulate it.

## Configuration
`config/app.yaml` holds non-secret defaults; environment variables (`.env`) override them — see `.env.example`.
Secrets (`MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`) have no default; a missing value produces a clear `ConfigError`.
Key knobs: `REPLAY_EVENTS_PER_SECOND`, `SYMBOLS`, `STREAM_WINDOW_SECONDS`, `ANOMALY_VOLUME_MULTIPLIER`, `ANOMALY_BASELINE_EVENTS`, `VOLATILITY_WINDOW`.

## Offline use
`make data` downloads real daily bars once through yfinance (no key). If the download fails, existing data is untouched. Without any network after images are
built, use `make replay-sample` (deterministic synthetic data). Synthetic events carry `source=synthetic_replay` and `synth-…` ids, so they never collide with real bars; the batch job reads only `historical_replay` unless told otherwise (`run_batch_job.py --source synthetic_replay`).

## Troubleshooting
| Symptom | Cause / fix |
|---|---|
| `docker: unknown command: docker compose` | add `cliPluginsExtraDirs` to `~/.docker/config.json` |
| Cannot connect to the Docker daemon | macOS: `colima start --cpu 4 --memory 10`; Windows: start Docker Desktop and wait until it says "Engine running" |
| Windows: `'make' is not recognized` | use `py dev.py <target>`; make is only a shortcut on macOS/Linux |
| Windows: `Python … is not supported` from `dev.py setup` | the pinned numpy/pyarrow need Python 3.10–3.12: `py -3.11 dev.py setup` |
| Windows: `bind: An attempt was made to access a socket in a way forbidden by its access permissions` | Hyper-V reserved the port; check `netsh interface ipv4 show excludedportrange protocol=tcp`, then `net stop winnat` and `net start winnat` (admin shell) |
| Containers killed / Spark `OutOfMemoryError` | give the Docker VM more memory (Colima `--memory 10`; Docker Desktop Resources or `.wslconfig`) |
| MinIO image pull denied | MinIO removed its official images; the compose file uses `bitnamilegacy/minio:2024.12.18` |
| Dashboard says "streaming job not reporting" | `docker compose --profile app up -d streaming-job`; check `docker compose logs streaming-job` |
| Dashboard live tab empty | replay: the autopilot refills it within a minute (check the left panel and `docker compose logs ops-worker`); delayed Yahoo: switch the toggle on (new bars only during US trading hours) |
| Replaying again changes nothing | duplicates are ignored by design — use **Replay from scratch** in Manual controls (or `make clean-streaming`) |
| Port already in use (acceptance/recovery tests) | they need the main stack down: `make down` |
| Streaming latency high right after replay | the job is draining a backlog; latency = queueing time |
| `ops-worker` logs `YFRateLimitError: Too Many Requests` | Yahoo throttles; the feed keeps retrying every poll and keeps its backfill. yfinance must be ≥ 0.2.55 (uses `curl_cffi`); we pin 0.2.66. Raise `LIVE_POLL_SECONDS` if it persists |
| Live tab shows no new bars | outside US trading hours (13:30–20:00 UTC, weekdays) Yahoo has no new bars; the backfill shows the last session |
| `make up` fails with `image … already exists` | build images once: `make images` (the targets already do this) |
| Spark `Illegal Parquet type … TIMESTAMP(NANOS)` | write Parquet with microsecond timestamps (the archiver does) |

## Tests
`make test` (host), `make test-spark` (Spark image), `make acceptance` (isolated clean stack). Experiments: `make experiments`, `make recovery`, `make report`. On Windows: `py dev.py test`, `py dev.py test-spark`, and so on.
