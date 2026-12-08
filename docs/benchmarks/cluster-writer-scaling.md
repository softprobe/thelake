# TheLake Cluster Mode Benchmark Report: Single-Workspace Linear Writer Scaling, PostgreSQL Catalog Contention, and S/M/L Read Evaluation

**Date:** 2026-12-08
**Images:** `softprobe/thelake:staging-8954acde88aa3d0545cd7fe4e6ce8587686f432d` (DuckDB `CALL ducklake_add_data_files` baseline and Phase 1) and `2da5750` (direct PostgreSQL DuckLake `1.1` catalog registration)
**Infrastructure:** GKE Autopilot (`us-central1`) + Google Cloud Storage (`gs://softprobe-thelake/bench/...`) + in-cluster PostgreSQL 17
**Tracking:** `softprobe/dev#418`, `softprobe/dev#421`, `softprobe/dev#437`

---

## Executive Summary

1. **Direct PostgreSQL catalog registration pushes single-workspace ingestion to `1.22 GB/s` (`98.6%` linear at `16W`).** Against an oversized PostgreSQL pod (`8 vCPU / 32 GiB`, `1 GiB` memory-backed `/dev/shm`), sustained durable throughput scales from **`77.60 MB/s`** (`1W`) to **`152.71 MB/s`** (`2W`, `1.97x`, `98.4%` linear), **`296.60 MB/s`** (`4W`, `3.82x`, `95.6%` linear), **`578.29 MB/s`** (`8W`, `7.45x`, `93.2%` linear), and **`1,224.49 MB/s`** (`1,274.87 MB/s` overlap, `39,357` spans/s, **`15.78x`**, **`98.6%` linear**, **`117.20 GB`** Parquet written to GCS in `71.9s`) at `16W` (`2` driver pods, `bufferSizeMb=128`, `701/701` `direct_pg` commits, `0` fallbacks, `0` dropped flushes, `0` pod restarts, **`2,738,624 / 2,738,624` = `100.0%` committed rows**).
2. **Direct PostgreSQL registration removes the `CALL ducklake_add_data_files` contention cliff.** Comparing `16W (2d)` baseline (`64 MiB`, `64 MiB` `/dev/shm`, DuckDB) -> Phase 1 (`128 MiB`, `1 GiB` `/dev/shm`, DuckDB) -> Phase 2 (`128 MiB`, `1 GiB` `/dev/shm`, Direct PG): `register_ms` p50 drops from `305 -> 302 -> 78 ms` (`-74.4%`), p95 drops from `1,503 -> 937 -> 262 ms` (`-82.6%`), max drops from `10,461 -> 2,850 -> 470 ms` (`-95.5%`), registration share of flush wall drops from `33.0% -> 14.8% -> 4.40%`, PostgreSQL `xact_rollback` drops `120x` from `2,043` (`4.19%`) -> `821` (`1.70%`) -> **`17` (`0.042%`)**, and peak PostgreSQL CPU drops from `966m` (`12.1%`) -> `527m` (`6.6%`) -> **`389m` (`4.9%`)**.
3. **Single-session read out of `117.20 GB` (`701` Parquet files, `2.74M` spans in GCS) completes in `242-244 ms` warm (`p50`).** Immediately after the `16W (2d)` direct-PG run, both driver pods read their unique `32`-span (`1,049,280`-byte full payload) probe sessions from `thelake-reader` (`2 vCPU / 4 GiB`, peak `225m` CPU / `328 MiB` RAM) with `0` errors: cold read took `731.4 ms` and `1,477.2 ms`, and `10` warm reads per probe took **`242.1 ms` and `244.2 ms` p50** (`249.0 ms` and `255.0 ms` p95).
4. **S/M/L full-payload session reads scale `6.45x` from Small to Large (`0` errors, `0` completeness failures, `sql_gate: true`).** Warm session reconstruction scales from `5.09 MB/s` (`Small`, `1R`) to `15.82 MB/s` (`Medium`, `2R`) and `32.87 MB/s` (`Large`, `4R`), with promoted columns `1.10x-2.16x` faster than `VARIANT` on point lookups and `2.92x-6.12x` faster on `GROUP BY` aggregations.

---

## 1. Test Methodology & Environment

### Single-Workspace Writer Scaling Sweep (`1W` to `16W`)

To isolate pure single-workspace horizontal write scaling without burst-timer or PostgreSQL resource confounders:

- **PostgreSQL (fixed oversized pod for all points):** `postgres:17`, `8 vCPU`, `32 GiB RAM`, `shared_buffers = 8GB`, `max_connections = 500`, `20 GiB` PVC.
- **Writers (identical pod spec for all points):** `4 vCPU`, `8 GiB RAM`, `10 GiB ephemeral-storage`, `writerPoolSize = 4`, `maxConcurrentFlushes = 2`, `flushIntervalSeconds = 1`, `bufferSizeMb = 64`, `maintenanceEnabled = false`, `dataInliningRowLimit = 0`.
- **Workload:** `tool_agent` profile (`4` traces/session, `8` spans/trace = `32` spans/session, `8 KiB` request body + `24 KiB` response body per span, realistic entropy), batched at `5` sessions (`160` spans, `~5.18 MB` raw JSON / `~5.08 MB` Protobuf) per HTTP `POST /v1/traces` with `Connection: close` for even L4 Service distribution across all writer pods.
- **Load generator:** pre-encoded ring of `64` distinct Protobuf batches (`8 vCPU / 8 GiB` driver pod, `0.40–0.74` CPU cores used) running for `60s` steady state after a `max(8, 4 * writers)` warmup burst to complete `CatalogPool` + DDL initialization before `t_start`.
- **Durability verification:** after the `60s` window and an `8s` drain wait, `scripts/perf/sql/pg_committed_files_summary.sql` verifies committed `record_count` and `file_size_bytes` directly in `ducklake_data_file` against HTTP-acked spans, while `scripts/perf/sql/pg_live_contention_sample.sql` samples `pg_stat_activity`, `pg_locks`, and `pg_stat_database` every `3s` during the run.

---

## 2. Single-Workspace Horizontal Writer Scaling (`1W` -> `16W`)

![Single-Workspace Horizontal Writer Scaling](assets/writer-linear-scaling.png)

| Writers | Drivers / Concurrency | Wall Time | Durable Rate (Raw JSON) | Spans/sec | Scale vs 1W (Linearity) | Committed / Sent Rows | Committed Parquet (Files) | Driver / Writer Peak / PG Peak CPU |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1W** | 1 / c=16 | 60.71s | **77.60 MB/s** | 2,396 | 1.00x (100.0%) | `146,720 / 146,720` (100%) | 6.95 GB (72) | 0.50c / 1.64c / 0.14c |
| **2W** | 1 / c=32 | 61.77s | **152.71 MB/s** | 4,714 | 1.97x (98.4%) | `292,480 / 292,480` (100%) | 13.59 GB (146) | 0.40c / 1.50c / 0.17c |
| **4W** | 1 / c=64 | 64.50s | **296.60 MB/s** | 9,156 | 3.82x (95.6%) | `593,120 / 593,120` (100%) | 27.52 GB (294) | 0.56c / 1.54c / 0.23c |
| **8W** | 1 / c=128 | 62.84s | **578.29 MB/s** | 17,853 | 7.45x (93.2%) | `1,126,880 / 1,126,880` (100%) | 50.35 GB (554) | 0.55c / 1.67c / 0.38c |
| **16W (1d, 64MB)** | 1 / c=256 | 61.53s | 783.65 MB/s | 24,192 | 10.10x (63.1%) | `1,498,880 / 1,498,880` (100%) | 66.03 GB (824) | 0.74c (NIC cap `6.14 Gbps`) / 1.71c / 0.52c |
| **16W (2d, 64MB, 64MiB shm)** | 2 / c=256 | 66.73s | 991.30 MB/s (`1,010.8` overlap) | 31,203 | 12.78x (79.9%) | `1,921,120 / 2,062,560` (93.1%) | 88.33 GB (948) | 0.50c + 0.45c / 1.42c / 0.97c |
| **16W (2d, 128MB, 1GiB shm, DuckDB)** | 2 / c=256 | 66.56s | 1,133.51 MB/s (`1,139.7` overlap) | 35,002 | 14.61x (91.3%) | `2,349,440 / 2,349,440` (100%) | 101.24 GB (599) | 0.54c + 0.73c / 1.63c / 0.53c |
| **16W (2d, 128MB, 1GiB shm, Direct PG)** | 2 / c=256 | 71.90s | **1,224.49 MB/s** (`1,274.9` overlap) | **39,357** | **15.78x (98.6%)** | **`2,738,624 / 2,738,624` (100%)** | **117.20 GB (701)** | 0.58c + 0.60c / 2.12c / 0.39c |

### Driver Network Ceiling vs. True System Limit

At `16W (1d)`, throughput flattened at `783.65 MB/s` even though per-flush `total_ms` dropped (`1,330 ms` vs `1,476 ms` at `8W`) and writer CPU stayed at `43%`. Checking the wire egress arithmetic (`47,246.9 MB / 61.53s = 767.8 MB/s = 6.14 Gbps`) identified a single-pod GKE Autopilot TCP egress ceiling on `scale-driver`. Splitting load generation across `2` parallel driver pods targeting the same single workspace (`16W (2d)`) raised throughput to `991.3 MB/s` (`~1.01 GB/s` overlap) and exposed the true `CALL ducklake_add_data_files` contention cliff.

---

## 3. Proof of `CALL ducklake_add_data_files` Contention in PostgreSQL

![Proof of CALL ducklake_add_data_files Contention](assets/ducklake-register-contention.png)

| Writers | Flushes/sec | `encode_ms` (p50 / p95) | `upload_ms` (p50 / p95) | **`register_ms` (p50 / p95 / max)** | `register_ms` % of Flush | PG Commits | PG Rollbacks (`%`) | Dropped Flushes |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1W** | 1.2 /s | 400 / 691 ms | 826 / 966 ms | **136 / 323 / 354 ms** | 11.6% | 2,559 | 20 (`0.78%`) | 0 |
| **2W** | 2.4 /s | 395 / 624 ms | 794 / 1,093 ms | **143 / 367 / 462 ms** | 12.6% | 5,019 | 50 (`1.00%`) | 0 |
| **4W** | 4.6 /s | 378 / 594 ms | 755 / 971 ms | **161 / 427 / 618 ms** | 14.8% | 8,765 | 161 (`1.84%`) | 0 |
| **8W** | 8.8 /s | 404 / 603 ms | 751 / 926 ms | **276 / 716 / 3,630 ms** | 22.3% | 22,192 | 673 (`3.03%`) | 0 |
| **16W (1d, 64MB)** | 13.4 /s | 331 / 455 ms | 669 / 884 ms | **269 / 847 / 4,087 ms** | 26.4% | 38,390 | 1,217 (`3.17%`) | 0 |
| **16W (2d, 64MB, 64MiB shm)** | 15.2 /s | 363 / 475 ms | 778 / 999 ms | **305 / 1,503 / 10,461 ms** | **33.0%** | 48,705 | **2,043 (`4.19%`)** | **68 (`6.9%` rows)** |
| **16W (2d, 128MB, 1GiB shm, DuckDB)** | 9.0 /s | 765 / 1,289 ms | 1,350 / 1,823 ms | 302 / 937 / 2,850 ms | 14.8% | 47,573 | 821 (`1.70%`) | 0 (`0%` rows) |
| **16W (2d, 128MB, 1GiB shm, Direct PG)** | **9.8 /s** | 730 / 1,190 ms | 1,435 / 1,956 ms | **78 / 262 / 470 ms** | **4.40%** | 40,627 | **17 (`0.042%`)** | **0 (`0%` rows)** |

### Post-Ingest Single-Session Read Latency (Against `117.20 GB` / `701` Parquet Files)

Immediately after the `16W (2d)` direct-PG run drained, each driver pod read its unique `32`-span (`1,049,280`-byte full payload) probe session via `GET /v1/sessions/{session_id}?from=...&to=...` against `thelake-reader` (`1` replica, `2 vCPU / 4 GiB`, peak `225m` CPU / `328 MiB` RAM):

| Probe Session | Spans / Payload Returned | Errors | Cold Read | Warm p50 (10 reads) | Warm p95 (10 reads) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Driver 1 (`bench-tool_agent-999999-7eeb4b69`) | `32 / 32` (`1,049,280 B`) | `0` | `1,477.2 ms` | **`242.1 ms`** | `255.0 ms` |
| Driver 2 (`bench-tool_agent-999999-631670db`) | `32 / 32` (`1,049,280 B`) | `0` | `731.4 ms` | **`244.2 ms`** | `249.0 ms` |

### Key Evidence

1. **Encode and GCS upload scale linearly without degradation:** across `1W` to `16W`, `encode_ms` p50 remains `331–404 ms` and `upload_ms` p50 remains `669–826 ms` while uploading up to `88.33 GB` of Parquet in `66.7s`.
2. **PostgreSQL CPU is never saturated:** peak PostgreSQL CPU is `138m` (`1.7%` of `8` vCPU) at `1W`, `375m` (`4.7%`) at `8W`, and `966m` (`12.1%`) at `16W (2d)`.
3. **Optimistic snapshot retries in `CALL ducklake_add_data_files` drive the non-linearity:** `register_ms` p95 climbs `4.65x` (`323 ms -> 1,503 ms`), max latency climbs `29.5x` (`354 ms -> 10,461 ms`), `register_ms` grows from `11.6%` to `33.0%` of flush wall time, and PostgreSQL `xact_rollback` rises monotonically (`0.78% -> 1.00% -> 1.84% -> 3.03% -> 4.19%`).
4. **Conflict-resolution `/dev/shm` exhaustion at `16W (2d)`:** `68` background flushes failed after HTTP `200` ack with:
   ```text
   WARN softprobe_runtime::ingest::coalesce: coalesce background flush failed after OTLP ack:
   execute_batch failed: TransactionContext Error: Failed to commit DuckLake transaction -
   failed to get snapshot and snapshot changes for conflict resolution:
   Failed to fetch header for COPY: ERROR: could not resize shared memory segment
   "/PostgreSQL..." to ... bytes: No space left on device
   ```
   Kubernetes mounts `/dev/shm` at `64 MiB` by default on `thelake-postgres-0`. Under `16W` conflict resolution (`2,043` rollbacks), PostgreSQL dynamic shared memory segments exhausted `/dev/shm`.

---

## 4. S/M/L Cluster Read Scaling & Promoted vs. `VARIANT` SQL

![S/M/L Read Scaling and VARIANT SQL](assets/sml-read-scaling.png)

Executed via `scripts/perf/run_cluster_bench.sh` (`SKIP_VARIANT_INGEST=0`, `ducklake.dataInliningRowLimit=0`, `query.sql_gate=true`, `DAYS=3`, `ENTROPY=realistic`, `FORMAT=protobuf`). All three tiers completed with **`0` errors**, **`0` completeness failures**, **`0` pod restarts**, and clean namespace + GCS teardown.

| Size | Topology | Workload | Cold Read (MB/s / qps / p50) | Warm Read Median (MB/s / qps / p50) | Point Lookup (Promoted vs `VARIANT`) | Group By Workflow (Promoted vs `VARIANT`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Small** | 1W/1R (2 vCPU) | 100 sess, c=8 | 4.71 MB/s / 4.55 / 1,811.5 ms | 5.09 MB/s / 4.92 / 1,614.7 ms | 128.1 ms vs 167.1 ms (`1.30x`) | 70.0 ms vs 204.5 ms (`2.92x`) |
| **Medium** | 4W/2R (4 vCPU) | 200 sess, c=16 | 12.88 MB/s / 12.44 / 1,164.7 ms | 15.82 MB/s / 15.27 / 944.0 ms | 290.6 ms vs 318.8 ms (`1.10x`) | 90.8 ms vs 268.2 ms (`2.95x`) |
| **Large** | 8W/4R (4 vCPU) | 400 sess, c=32 | 23.05 MB/s / 22.25 / 1,374.2 ms | 32.87 MB/s / 31.74 / 937.4 ms | 1,824.6 ms vs 3,935.8 ms (`2.16x`) | 97.7 ms vs 597.6 ms (`6.12x`) |

### Note on Short Burst Ingest Numbers in `run_cluster_bench.sh`

In the `100/200/400`-session S/M/L runs above, reported burst durable ingest was `17.44 / 13.03 / 23.84 MB/s` because `0.22–4.61s` bursts were dominated by three fixed latencies: (1) `values-large.yaml` inheriting `flushIntervalSeconds = 5` and `bufferSizeMb = 256` (`eager = 128 MiB`, causing all 8 pods to sit idle for `4.96–5.37s` on a `50.8 MB/pod` burst), (2) `wait_until_session_readable` polling `GET /v1/sessions/{id}` without `from`/`to` (waiting up to `10s` for `session_summary` `reducer_interval_ms: 10000`), and (3) `3.0–4.6s` cold workspace `CatalogPool` initialization. The sustained `60s` sweep in Section 2 removes those confounders and measures true steady-state scaling.

---

## 5. Reproduction & Next Steps

### Reproduce Locally and on GKE

```bash
# Single-workspace horizontal scaling sweep (1W, 2W, 4W, 8W, 16W) on GKE + GCS
WRITERS=1  DRIVERS=1 CONCURRENCY=16  DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=2  DRIVERS=1 CONCURRENCY=32  DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=4  DRIVERS=1 CONCURRENCY=64  DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=8  DRIVERS=1 CONCURRENCY=128 DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=16 DRIVERS=2 CONCURRENCY=128 DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh

# Graduated local make test-perf gate (full-payload session + VARIANT query)
make test-perf PERF_SUITE=session
```

### Engineering Follow-Ups

1. **Completed (`1 GiB` `/dev/shm` + `128 MiB` flush batches, PR #206):** `deploy/helm/thelake-cluster/templates/postgres.yaml` mounts a `1 GiB` memory-backed `emptyDir` at `/dev/shm` (`postgres.shmSize: 1Gi`), and `values-large.yaml` / `run_writer_scaling_sweep.sh` default to `writer.bufferSizeMb=128`. This eliminated all `16W` flush drops (`2,349,440 / 2,349,440` committed rows) and raised `16W` throughput to `1,133.51 MB/s` (`91.3%` linear).
2. **Completed (Direct PostgreSQL DuckLake `1.1` catalog registration, `softprobe/dev#437`, PR #207):** `DirectCatalogRegistrar` registers uploaded Parquet files in one advisory-locked PostgreSQL transaction per flush without GCS footer re-reads or DuckDB optimistic snapshot retries, raising `16W` single-workspace throughput to `1,224.49 MB/s` (`15.78x`, `98.6%` linear, `117.20 GB` Parquet in `71.9s`), cutting `register_ms` p95 by `82.6%` (`1,503 -> 262 ms`, max `10,461 -> 470 ms`), cutting PostgreSQL rollbacks `120x` (`4.19% -> 0.042%`), and keeping warm single-session reads at `242-244 ms` p50 against `117.20 GB` of Parquet in GCS.
