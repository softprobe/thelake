# TheLake Cluster Performance Benchmark

**Date:** 2026-12-08
**Release:** `ghcr.io/softprobe/thelake:sha-642d01eaabaef33d0cd57ce02af80c6e645d518a`
**Infrastructure:** GKE Autopilot (`us-central1`), Google Cloud Storage, PostgreSQL 17

---

## Headline Results

- **`2.98 GB/s` sustained full-payload ingestion into a single workspace (`177,515` spans/sec, `1,109` full AI sessions/sec):** `32` writer pods (`4 vCPU / 8 GiB` each, `1` pod/node) sustain **`2,976.2 MB/s`** HTTP ingest and **`2,891.2 MB/s`** committed Parquet flush to GCS, writing **`394.13 GB`** of Zstd-compressed Parquet (`17,744,960` spans across `2,703` files) with **`100.0%` committed rows** verified in PostgreSQL `ducklake_data_file`.
- **Linear horizontal scaling across a `32x` cluster expansion (`94.6%` HTTP / `96.2%` committed flush):** throughput scales cleanly from `98.4 MB/s` (`1W`) to `215.7 MB/s` (`2W`), `422.1 MB/s` (`4W`), `754.5 MB/s` (`8W`), `1,438.6 MB/s` (`16W`), and `2,976.2 MB/s` (`32W`) against a single PostgreSQL 17 catalog pod (`8 vCPU / 32 GiB`), with `register_ms` p50 flat at **`7-12 ms`** and PostgreSQL peak CPU at **`8.5%`**.
- **Sub-500ms full-session reconstruction out of `394.1 GB` in GCS (`204-423 ms` warm p50):** reading a complete `160`-span, `2.50 MiB` full-payload session via `GET /v1/sessions/{session_id}` takes `206.8 ms` p50 at `88 GB` (`8W`), `310.9 ms` p50 at `133 GB` (`16W`), and `423.1 ms` p50 at `394.1 GB` (`32W`, `17.74M` spans, `2,703` Parquet files) on a single `2 vCPU / 4 GiB` reader pod with `0` read errors.
- **Full-payload S/M/L read scaling and promoted columns:** warm multi-session read throughput scales `6.45x` from Small (`1R`, `5.09 MB/s`) to Medium (`2R`, `15.82 MB/s`) and Large (`4R`, `32.87 MB/s`), with workspace-promoted columns `1.10x-2.16x` faster than `VARIANT` on point lookups and `2.92x-6.12x` faster on `GROUP BY` aggregations.

![TheLake Cluster Performance: 2.98 GB/s Full-Payload Ingest & Sub-500ms Session Reads](assets/writer-linear-scaling.png)

---

## 1. Sustained Full-Payload Ingestion & Single-Session Read (`1W` to `32W`)

### Workload & Measurement Methodology

- **Payload profile (`agent_16k`):** `160` spans per session (`20` traces x `8` spans), carrying **`4 KiB` request body + `12 KiB` response body = `16 KiB` full payload per span** (`2.50 MiB` full payload per session, realistic entropy, zero truncation), sent as OTLP Protobuf (`2` sessions = `320` spans = `~5.1 MB` per HTTP `POST /v1/traces`).
- **Writers:** `1` to `32` `thelake-writer` pods (`4 vCPU / 8 GiB` each, `podAntiAffinity` placing `1` writer per GKE Autopilot node across all arms, `bufferSizeMb=128`, `flushIntervalSeconds=1`, `dataInliningRowLimit=0`, Zstd Parquet sorted by `session_id, timestamp, trace_id`, 3-RTT pipelined direct PostgreSQL DuckLake `1.1` registration).
- **Reader:** `1` `thelake-reader` pod (`2 vCPU / 4 GiB`) serving `GET /v1/sessions/{session_id}?from=...&to=...` for a unique `160`-span (`2,624,960`-byte) probe session ingested into the same workspace.
- **Catalog:** `1` PostgreSQL 17 pod (`8 vCPU / 32 GiB`, `1 GiB` memory-backed `/dev/shm`, `shared_buffers=8GB`, `max_connections=800`).
- **Identical measurement across all 6 arms:** each scaling point runs in its own ephemeral GKE namespace, PostgreSQL StatefulSet, and GCS prefix (`DURATION=75s`, proportional load at `32` concurrent clients per writer). Every arm is measured with the exact same rolling `30s` sustained window for both HTTP ingest (`per_second` request buckets) and committed Parquet flushes (`direct_parquet_ingest` timestamps), verified directly against `ducklake_data_file` row counts, followed by cold + `10` warm single-session reads and full resource teardown.

### Results (`1W` to `32W`, Single Workspace)

| Writers | Sustained 30s HTTP Ingest | Committed 30s Parquet Flush | Spans / sec | Full Sessions / sec | Scale vs `1W` (HTTP / Flush) | Catalog `register_ms` p50 | Parquet Written | Single-Session Read (`160` spans, `2.5 MiB`) Warm p50 | PG Peak CPU |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1W** | **98.4 MB/s** | **93.9 MB/s** | 5,867 | 36.7 | 1.00x / 1.00x (100% / 100%) | 9 ms | 9.58 GB (54 files) | **204.5 ms** | 1.5% |
| **2W** | **215.7 MB/s** | **205.7 MB/s** | 12,864 | 80.4 | 2.19x / 2.19x (110% / 110%) | 7 ms | 19.46 GB (118 files) | **291.1 ms** | 1.8% |
| **4W** | **422.1 MB/s** | **397.9 MB/s** | 25,173 | 157.3 | 4.29x / 4.24x (107% / 106%) | 7 ms | 37.24 GB (233 files) | **212.2 ms** | 2.4% |
| **8W** | **754.5 MB/s** | **639.3 MB/s** | 45,003 | 281.3 | 7.67x / 6.81x (95.9% / 85.1%) | 8 ms | 87.98 GB (553 files) | **206.8 ms** | 3.0% |
| **16W** | **1.44 GB/s** (`1,439 MB/s`) | **1.36 GB/s** (`1,364 MB/s`) | 85,803 | 536.3 | 14.62x / 14.52x (91.4% / 90.8%) | 9 ms | 133.34 GB (778 files) | **310.9 ms** | 4.0% |
| **32W** | **2.98 GB/s** (`2,976 MB/s`) | **2.89 GB/s** (`2,891 MB/s`) | **177,515** | **1,109.5** | **30.25x / 30.79x (94.6% / 96.2%)** | **12 ms** | **394.13 GB** (2,703 files) | **423.1 ms** | **8.5%** |

![TheLake Sustained Throughput & Catalog Efficiency](assets/cluster-ingest-efficiency.png)

### Key Observations

- **100.0% catalog durability across all 6 runs:** `30,999,520` committed rows across `4,439` Parquet files (`681.7 GB` total Zstd Parquet) verified directly in `ducklake_data_file` (`cat_rows >= ingested_spans` in every arm, `0` dropped flushes, `0` read errors).
- **3-RTT pipelined direct commits eliminate single-workspace catalog contention:** catalog registration stays flat at **`7-12 ms`** p50 from `1W` through `32W` (`<0.6%` of flush wall time), keeping the single `8 vCPU` PostgreSQL catalog at `8.5%` peak CPU (`683m`) at `2.98 GB/s`.
- **Session-sorted Parquet keeps reads sub-500ms at nearly 400 GB:** sorting each Parquet file by `session_id, timestamp, trace_id` lets DuckLake zone-map pruning skip >99% of files in GCS so reconstructing a complete `2.50 MiB` (`160`-span) session stays at `204-423 ms` warm p50 (`789 ms` cold at `394.1 GB`).

---

## 2. Workspace Column Promotion (`Promoted` vs. `VARIANT` SQL) & S/M/L Read Scaling

![S/M/L Read Scaling and Promoted vs VARIANT SQL](assets/sml-read-scaling.png)

thelake stores flexible span attributes in DuckLake `VARIANT` / `MAP` columns so teams never drop fields or manage ingest-time schemas, while **workspace-scoped column promotion** materializes hot filter and grouping keys into typed Parquet columns. That enables DuckDB vectorized column scans and Parquet row-group pruning without re-ingesting historical data.

Executed on GKE + GCS via `scripts/perf/run_cluster_bench.sh` (`SKIP_VARIANT_INGEST=0`, `ducklake.dataInliningRowLimit=0`, `query.sql_gate=true`, `DAYS=3`, `ENTROPY=realistic`, `FORMAT=protobuf`). All three tiers completed with `0` errors, `0` completeness failures, and `0` pod restarts.

| Size | Topology | Workload | Cold Read (MB/s / qps / p50) | Warm Read Median (MB/s / qps / p50) | Point Lookup (`Promoted` vs. `VARIANT`) | `GROUP BY` Workflow (`Promoted` vs. `VARIANT`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Small** | 1W/1R (2 vCPU) | 100 sess, c=8 | 4.71 MB/s / 4.55 / 1,811.5 ms | 5.09 MB/s / 4.92 / 1,614.7 ms | 128.1 ms vs. 167.1 ms (**1.30x faster**) | 70.0 ms vs. 204.5 ms (**2.92x faster**) |
| **Medium** | 4W/2R (4 vCPU) | 200 sess, c=16 | 12.88 MB/s / 12.44 / 1,164.7 ms | 15.82 MB/s / 15.27 / 944.0 ms | 290.6 ms vs. 318.8 ms (**1.10x faster**) | 90.8 ms vs. 268.2 ms (**2.95x faster**) |
| **Large** | 8W/4R (4 vCPU) | 400 sess, c=32 | 23.05 MB/s / 22.25 / 1,374.2 ms | **32.87 MB/s** / 31.74 / 937.4 ms | 1,824.6 ms vs. 3,935.8 ms (**2.16x faster**) | **97.7 ms vs. 597.6 ms (6.12x faster)** |

### Promoted Column Takeaways

- **Up to `6.12x` faster `GROUP BY` aggregations at scale:** as dataset volume grows from Small (`100` sessions) to Large (`400` sessions), `VARIANT` `GROUP BY` latency increases from `204.5 ms` to `597.6 ms` while the promoted typed column stays nearly flat at **`70.0-97.7 ms`**.
- **Up to `2.16x` faster point lookups on GCS Parquet:** promoted columns avoid per-row `VARIANT` decoding on large scans (`1,824.6 ms` vs. `3,935.8 ms` at Large scale), matching the single-node DuckLake `1.1` microbenchmark (`15.63 ms` promoted vs. `25.07 ms` `VARIANT` = `1.60x` faster on flushed Parquet; `13.92 ms` vs. `16.13 ms` on inlined PostgreSQL tail — see [`variant-ducklake-1-1.md`](variant-ducklake-1-1.md)).
- **Near-linear reader scaling (`6.45x` from `1R` to `4R`):** warm full-payload multi-session read throughput scales from `5.09 MB/s` (`1R`, `2 vCPU`) to `15.82 MB/s` (`2R`, `4 vCPU`) and `32.87 MB/s` (`4R`, `4 vCPU`) with `0` OOMs and `query.sql_gate=true`.

---

## 3. Reproduce

```bash
# Single-workspace horizontal scaling sweep (1W to 32W) on GKE + GCS
# Default profile: agent_16k (160 spans/session, 4 KiB req + 12 KiB resp = 16 KiB/span)
WRITERS=1  DRIVERS=1 CONCURRENCY=32  DURATION=75 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=2  DRIVERS=1 CONCURRENCY=64  DURATION=75 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=4  DRIVERS=1 CONCURRENCY=128 DURATION=75 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=8  DRIVERS=2 CONCURRENCY=128 DURATION=75 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=16 DRIVERS=4 CONCURRENCY=128 DURATION=75 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=32 DRIVERS=8 CONCURRENCY=128 DURATION=75 bash scripts/perf/run_writer_scaling_sweep.sh

# Local regression gate (full-payload session + VARIANT query)
make test-perf PERF_SUITE=session
```
