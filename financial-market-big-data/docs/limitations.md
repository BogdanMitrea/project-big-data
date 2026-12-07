# Limitations

- **Single machine.** One Kafka broker (replication factor 1), Spark `local[*]` in one container, one Redis, one MinIO. No fault tolerance against host/VM loss; partition and scaling experiments show behaviour on 4 vCPUs only and say nothing about a cluster.
- **Simulated streaming by default.** The default stream is a replay of historical daily bars. Daily bars mean few events per window; throughput experiments use the replay at artificial speeds.
- **Delayed, unofficial live data.** The optional live feed uses Yahoo Finance through yfinance: about 15 minutes delayed, unofficial, rate-limited without notice, no new bars outside US trading hours. Live bars are not archived to the data lake, so the batch layer only covers the replay/historical data.
- **Intraday seasonality.** On 1-minute bars the anomaly rule (trailing 20-bar mean) flags the normal volume surges at the open and close; it does not model time-of-day patterns.
- **Windows.** Event-time tumbling windows are implemented inside a stateful function (`applyInPandasWithState`), not Spark's built-in `window()`, because the volume baseline needs per-symbol history. Late/out-of-order events (older than the symbol's last processed event) are dropped, not re-windowed. Per-symbol order is guaranteed by Kafka keying.
- **Replays are idempotent by design**: a second replay of the same dataset is ignored by the streaming state (all events are duplicates). Use `make clean-streaming` to reprocess.
- **Small files.** The archive is partitioned by `event_date`; with 5 years of daily bars this yields thousands of tiny Parquet files (one per date × partition per flush). No compaction job exists; Spark still reads them but a production system would compact.
- **Kafka persistence (fixed 2026-10-29).** Kafka previously wrote to `/tmp/kafka-logs` inside the container, so topic contents did not survive container re-creation. It now writes to the volume; older experiment runs were not affected (they use fresh topics).
- **Archive duplicates.** At-least-once archival can produce duplicates (documented in `docs/architecture.md`); the batch job de-duplicates on `event_id`.
- **Redis series cap** (600 bars per symbol) and TTLs (24 h) mean the dashboard's live charts show recent data only; history comes from the lake.
- **Metrics availability.** Spark does not commit offsets to a Kafka consumer group, so broker-side consumer lag is not observable; experiments derive lag as `published − written`.
- **Dashboard visibility latency** was estimated (Redis latency + 3 s refresh), not measured end to end in a browser.
- **Anomaly rule** is a simple threshold on the ratio to the trailing mean of the previous 20 bars (anomalous bars enter the baseline). It does not model intraday seasonality; with daily bars this is not needed.
- **Company fundamentals** are annual (10-K) only, for the 9 companies (SPY is an ETF). P/E is computed only for the latest fiscal year: prices are split-adjusted, older EPS figures may not be. Companies tag figures differently in XBRL; the loader tries several concepts per field in priority order. No machine learning (out of scope).
- **Security.** Local-only: no TLS/auth on Kafka/Redis, credentials from `.env`. Do not expose the ports.
- **Dashboard visual QA.** Layout was verified by automated rendering (Streamlit AppTest: no exceptions, expected tables present) rather than a pixel-level review.

## Deviations from the plan

1. **MinIO image**: MinIO no longer publishes images/binaries (Docker Hub, Quay and `dl.min.io` archive are gone). We use `bitnamilegacy/minio:2024.12.18`, a frozen packaging of the same MinIO server. It is unmaintained — acceptable locally, not for production.
2. **Streaming implementation**: stateful `applyInPandasWithState` instead of `window()` + `foreachBatch` aggregation, for the baseline/anomaly rule and checkpointed state (see above). The pure logic is in `processing/stream_logic.py` so it is testable without a JVM.
3. **Extra modules** not in the target tree: `processing/spark_session.py`, `processing/stream_logic.py`, `dashboard/data_access.py`, `dashboard/theme.py`, `scripts/run_raw_archiver.py`, `scripts/run_streaming_job.py`, `scripts/run_recovery_experiment.py`, `scripts/run_experiments.py`, `scripts/generate_report.py`, `docker/`, `Makefile`.
4. **Processed layout** is `processed/dataset=<name>/run_id=<id>/` + `_latest.json` (versioned runs) instead of `event_date=` partitions, so reruns never corrupt earlier results.
5. **Notebooks** are not implemented (optional/exploration). `company_source.py` (SEC EDGAR) loads straight into MinIO `reference/` instead of going through Kafka, because fundamentals are a low-velocity reference dataset. The live adapter (`live_source.py`) uses delayed Yahoo data, not a real-time feed, and runs as a separate streaming instance.
7. **yfinance pinned to 0.2.66** (was 0.2.54): Yahoo rate-limits the older client; 0.2.55+ uses `curl_cffi`.
6. **Spark runs as containerized jobs** (decided with the user); host Python 3.11 is used only for unit tests and the dashboard smoke tests.
