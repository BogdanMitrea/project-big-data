# Experiments and performance evaluation

All numbers below were **measured on this machine** by `scripts/run_experiments.py` and `scripts/run_recovery_experiment.py`; raw results with full metadata are in `reports/experiments/*.json`. Values are mean ± sample standard deviation over the repeats. Nothing here is a capacity claim for other hardware.

## Hardware and software configuration

- Host: Apple M5 Pro, 24 GiB RAM, macOS 26.5.1 (arm64)
- Container VM (Colima): {"name":"default","status":"Running","arch":"aarch64","cpus":4,"memory":10737418240,"disk":42949672960,"runtime":"docker"}
- Docker: Docker version 29.9.0, build f415da838b; Compose: 5.6.0
- Kafka 3.8.1 (KRaft, 1 broker), Spark 3.5.3 (Scala 2.12, Java 17, `local[*]`), Python 3.10 in Spark image / 3.11 app image, Redis 7.4.1, MinIO 2024.12.18, spark-sql-kafka-0-10_2.12:3.5.3

## 1. Throughput, lag and latency vs event production rate

Workload: 12,540 real daily bars (dataset `3733d3fe5f50`), topic with 3 partitions, 3 repeats after a discarded warm-up run. Spark: `{"master": "local[*]", "state_partitions": 4, "trigger_seconds": 0.5, "max_offsets_per_trigger": 20000, "shuffle_partitions_batch": 8}`.

| Target rate (ev/s) | Published (ev/s) | Processed (ev/s) | Max lag (events) | Latency p50 (ms) | Latency p95 (ms) | Completed |
|---|---|---|---|---|---|---|
| 500 | 500 ± 0 | 496 ± 8 | 422 ± 181 | 466 ± 23 | 680 ± 43 | 3/3 |
| 2000 | 2,000 ± 0 | 1,885 ± 5 | 1,352 ± 27 | 555 ± 5 | 982 ± 7 | 3/3 |
| 8000 | 7,983 ± 7 | 3,142 ± 247 | 10,675 ± 258 | 2,476 ± 31 | 2,861 ± 100 | 3/3 |
| unthrottled | 13,230 ± 226 | 3,460 ± 35 | 12,153 ± 59 | 2,472 ± 31 | 3,209 ± 32 | 3/3 |

Latency = time a result became visible in Redis minus the event's `ingestion_timestamp` (stamped by the producer at publish time). Lag = events published − results written (Spark does not commit offsets to a Kafka consumer group, so broker-side lag is not available). Ingestion→dashboard visibility is the Redis latency above plus the dashboard's 3 s refresh interval (not separately measured).

![throughput](../reports/experiments/charts/throughput.png)
![latency](../reports/experiments/charts/latency.png)

## 2. Kafka partition count

Workload: 12,540 events published unthrottled, 3 repeats, Spark `local[*]` (single machine, one consumer application). Partitions bound the *possible* parallelism of the Kafka source; they are not guaranteed to help.

| Partitions | Processed (ev/s) | Max lag (events) | Latency p50 (ms) | Latency p95 (ms) |
|---|---|---|---|---|
| 1 | 3,326 ± 170 | 12,300 ± 342 | 2,448 ± 120 | 3,145 ± 94 |
| 3 | 3,545 ± 94 | 12,147 ± 201 | 2,392 ± 90 | 3,121 ± 126 |
| 6 | 3,180 ± 74 | 12,204 ± 176 | 3,016 ± 40 | 3,730 ± 24 |

![partitions](../reports/experiments/charts/partitions.png)

## 3. Batch job scaling with dataset size

Synthetic data (seed 7), local file I/O; each measurement runs in a fresh process, wall time includes Spark startup; CPU and peak RSS are sampled from /proc for the Spark JVM. The last row uses 50 symbols so pairwise correlation (O(symbols^2) pairs) grows too. 2 repeats per size.

| Input rows | Execution time (s) | CPU time (s) | Avg CPU cores | Peak JVM RSS (MB) |
|---|---|---|---|---|
| 2,600 | 4.1 ± 0.4 | 10.1 ± 0.1 | 2.47 ± 0.20 | 635 ± 4 |
| 13,000 | 4.4 ± 0.0 | 11.3 ± 0.6 | 2.59 ± 0.14 | 526 ± 43 |
| 65,000 | 4.9 ± 0.0 | 12.8 ± 0.2 | 2.64 ± 0.04 | 676 ± 155 |
| 260,000 | 7.1 ± 0.4 | 19.5 ± 0.3 | 2.73 ± 0.09 | 754 ± 6 |
| 1,300,000 | 12.2 ± 0.3 | 31.6 ± 0.7 | 2.60 ± 0.00 | 1,424 ± 1 |

![batch](../reports/experiments/charts/batch_scaling.png)

## 4. Streaming recovery after SIGKILL

Workload: 5,000 events at 1000 ev/s, streaming container killed (`docker kill -s KILL`) at ~40% of results, restarted after production finished; checkpoint on a Docker volume. Isolated Compose project, 3 repeats.

| Repeat | Downtime (s) | Restart → heartbeat (s) | Restart → all results (s) | Missing results | Duplicate sink writes | State = uninterrupted run |
|---|---|---|---|---|---|---|
| 0 | 2.21 | 3.21 | 6.22 | 0 | 0 | True |
| 1 | 2.22 | 3.08 | 6.88 | 0 | 0 | True |
| 2 | 2.12 | 3.08 | 6.66 | 0 | 0 | True |

A *duplicate sink write* is a result written to Redis more than once (the micro-batch interrupted by the crash is re-run from the checkpoint: at-least-once). Redis writes are idempotent, so duplicates do not change the stored data; *missing* counts expected results absent from Redis after recovery.

## Observations (what the measurements above support)

- Up to ~2,000 ev/s the streaming job keeps up (processed ≈ published) with sub-second median latency; above ~3,000–3,500 ev/s processed throughput saturates on this 4-vCPU VM and the backlog (lag) grows, so latency becomes queueing time.
- More Kafka partitions did **not** raise throughput here: Spark runs in one local JVM, state is hash-partitioned independently of the topic, and the bottleneck is the Python stateful function plus Redis writes, not Kafka reads. Differences between 1, 3 and 6 partitions are small and 6 was lower; partitions matter once several consumers/executors can use them.
- Batch time grows sub-linearly at small sizes (fixed Spark start-up dominates) and roughly linearly with rows beyond that; the 50-symbol case also grows the O(symbols²) correlation join.
- Recovery: a hard kill lost no results and the final per-symbol state was identical to an uninterrupted run. Zero duplicate sink writes were observed; duplicates can occur only if the process dies between the Redis write and the checkpoint commit of a micro-batch (a narrow window, not hit in these runs), and would be harmless because Redis writes are idempotent.

