# TheLake Cluster Performance Benchmark

**Date:** 2026-12-08
**Release:** `ghcr.io/softprobe/thelake:sha-1c42f9bf076648bba7a74ceedf1879cdffd28599`
**Infrastructure:** GKE Autopilot (`us-central1`), Google Cloud Storage, PostgreSQL 17

---

## Headline Results

- **`2.18 GB/s` sustained durable ingestion into a single workspace (`130,132` spans/sec, `813` full AI sessions/sec):** `32` writer pods (`4 vCPU / 8 GiB` each) write **`196.54 GB`** of Zstd-compressed Parquet (`8,729,120` spans) to GCS in `67s` with **`0` HTTP errors**, **`0` dropped flushes**, and **`100.0%` committed rows** verified in PostgreSQL `ducklake_data_file`.
- **Linear horizontal scaling through `16W` (`1.40 GB/s`, `14.78x`, `92.4%` linear):** throughput scales cleanly from `95.0 MB/s` (`1W`) to `201.1 MB/s` (`2W`), `385.4 MB/s` (`4W`), `745.6 MB/s` (`8W`, `98.1%` linear), `1,404.0 MB/s` (`16W`, `92.4%` linear), and `2,181.8 MB/s` (`32W`) against one PostgreSQL catalog pod (`8 vCPU / 32 GiB`, peaking at `7.8%` CPU and `0.017%` rollbacks).
- **Sub-second full-session reconstruction out of `196.5 GB` in GCS (`199-422 ms` p50):** reading a complete `160`-span, `2.50 MiB` full-payload session via `GET /v1/sessions/{session_id}` takes `199.5 ms` p50 at `60 GB` (`8W`), `240.9 ms` p50 at `118 GB` (`16W`), and `422.2 ms` p50 at `196.5 GB` (`32W`, `8.73M` spans, `1,137` Parquet files) on a single `2 vCPU / 4 GiB` reader pod with `0` errors.
- **Full-payload S/M/L read scaling and promoted columns:** warm multi-session read throughput scales `6.45x` from Small (`1R`, `5.09 MB/s`) to Medium (`2R`, `15.82 MB/s`) and Large (`4R`, `32.87 MB/s`), with workspace-promoted columns `1.10x-2.16x` faster than `VARIANT` on point lookups and `2.92x-6.12x` faster on `GROUP BY` aggregations.

![TheLake Cluster Performance: 2.18 GB/s Full-Payload Ingest & Sub-Second Session Reads](assets/writer-linear-scaling.png)

---

## 1. Sustained Full-Payload Ingestion & Single-Session Read (`1W` to `32W`)

### Workload & Cluster Configuration

- **Payload profile (`agent_16k`):** `160` spans per session (`20` traces x `8` spans), carrying **`4 KiB` request body + `12 KiB` response body = `16 KiB` full payload per span** (`2.50 MiB` full payload per session, realistic entropy, zero truncation), sent as OTLP Protobuf (`2` sessions = `320` spans = `~5.1 MB` per HTTP `POST /v1/traces`).
- **Writers:** `1` to `32` `thelake-writer` pods (`4 vCPU / 8 GiB` each, `bufferSizeMb=128`, `flushIntervalSeconds=1`, `dataInliningRowLimit=0`, Zstd Parquet sorted by `session_id, timestamp, trace_id`, direct PostgreSQL DuckLake `1.1` registration).
- **Reader:** `1` `thelake-reader` pod (`2 vCPU / 4 GiB`) serving `GET /v1/sessions/{session_id}?from=...&to=...` for a unique `160`-span (`2,624,960`-byte) probe session ingested into the same workspace.
- **Catalog:** `1` PostgreSQL 17 pod (`8 vCPU / 32 GiB`, `1 GiB` memory-backed `/dev/shm`, `shared_buffers=8GB`, `max_connections=800`).
- **Isolation & verification:** each scaling point runs in its own ephemeral GKE namespace, PostgreSQL StatefulSet, and GCS prefix for `60s` steady state after warmup, verifies exact committed row counts directly in `ducklake_data_file`, measures cold + `10` warm full-session reads, and tears down all resources on exit.

### Results (`1W` to `32W`, Single Workspace)

| Writers | Sustained Ingest (Raw JSON) | Spans / sec | Sessions / sec | Scale vs `1W` | Committed / Sent Rows | Parquet Written (`60s`) | Single-Session Read (`160` spans, `2.5 MiB`) Warm p50 | PG Peak CPU / Rollbacks |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1W** | **95.0 MB/s** | 5,666 | 35.4 | 1.00x (100%) | `348,960 / 348,960` (100%) | 8.05 GB (45 files) | **303.8 ms** | 1.6% / 0.36% |
| **2W** | **201.1 MB/s** | 11,997 | 75.0 | 2.12x (106%) | `746,720 / 746,720` (100%) | 16.89 GB (98 files) | **260.9 ms** | 1.9% / 0.45% |
| **4W** | **385.4 MB/s** | 22,984 | 143.7 | 4.06x (101%) | `1,433,120 / 1,433,120` (100%) | 30.02 GB (187 files) | **259.9 ms** | 2.9% / 0.16% |
| **8W** | **745.6 MB/s** | 44,470 | 277.9 | 7.85x (98.1%) | `2,967,520 / 2,967,520` (100%) | 59.87 GB (390 files) | **199.5 ms** | 2.7% / 0.14% |
| **16W** | **1.40 GB/s** (`1,404 MB/s`) | 83,739 | 523.4 | 14.78x (92.4%) | `5,482,240 / 5,482,240` (100%) | 118.28 GB (713 files) | **240.9 ms** | 4.9% / 0.06% |
| **32W** | **2.18 GB/s** (`2,182 MB/s`) | **130,132** | **813.3** | 22.97x (71.8%) | `8,729,120 / 8,729,120` (100%) | **196.54 GB** (1,137 files) | **422.2 ms** | 7.8% / 0.02% |

![TheLake Sustained Throughput & Catalog Efficiency](assets/cluster-ingest-efficiency.png)

### Key Observations

- **100.0% durability across all 6 runs:** `19,707,680 / 19,707,680` spans across `2,570` Parquet files committed cleanly with `0` HTTP errors, `0` dropped flushes, and `0` read errors.
- **Zero-copy direct catalog commits keep PostgreSQL under 8% CPU:** even at `32W` (`2.18 GB/s`, `1,137` Parquet files committed in `~67s`), PostgreSQL peaks at `622m` CPU (`7.8%` of `8` vCPU) and `0.017%` transaction rollbacks. At `32W`, single-workspace commit serialization (`register_ms` `1,171 ms` p50, `34.3%` of flush wall) becomes the pacing factor for one hot workspace; multi-workspace deployments scale independently per catalog schema.
- **Session-sorted Parquet keeps reads sub-second at 200 GB:** sorting each Parquet file by `session_id, timestamp, trace_id` lets DuckLake zone-map pruning skip >99% of files in GCS so reconstructing a complete `2.50 MiB` (`160`-span) session stays at `199-422 ms` warm p50 (`880-1,051 ms` cold at `118-197 GB`).

---

## 2. S/M/L Cluster Read Scaling & Promoted vs. `VARIANT` SQL

![S/M/L Read Scaling and VARIANT SQL](assets/sml-read-scaling.png)

Executed via `scripts/perf/run_cluster_bench.sh` (`SKIP_VARIANT_INGEST=0`, `ducklake.dataInliningRowLimit=0`, `query.sql_gate=true`, `DAYS=3`, `ENTROPY=realistic`, `FORMAT=protobuf`). All three tiers completed with `0` errors, `0` completeness failures, and `0` pod restarts.

| Size | Topology | Workload | Cold Read (MB/s / qps / p50) | Warm Read Median (MB/s / qps / p50) | Point Lookup (Promoted vs `VARIANT`) | Group By Workflow (Promoted vs `VARIANT`) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Small** | 1W/1R (2 vCPU) | 100 sess, c=8 | 4.71 MB/s / 4.55 / 1,811.5 ms | 5.09 MB/s / 4.92 / 1,614.7 ms | 128.1 ms vs 167.1 ms (`1.30x`) | 70.0 ms vs 204.5 ms (`2.92x`) |
| **Medium** | 4W/2R (4 vCPU) | 200 sess, c=16 | 12.88 MB/s / 12.44 / 1,164.7 ms | 15.82 MB/s / 15.27 / 944.0 ms | 290.6 ms vs 318.8 ms (`1.10x`) | 90.8 ms vs 268.2 ms (`2.95x`) |
| **Large** | 8W/4R (4 vCPU) | 400 sess, c=32 | 23.05 MB/s / 22.25 / 1,374.2 ms | 32.87 MB/s / 31.74 / 937.4 ms | 1,824.6 ms vs 3,935.8 ms (`2.16x`) | 97.7 ms vs 597.6 ms (`6.12x`) |

---

## 3. Reproduce

```bash
# Single-workspace horizontal scaling sweep (1W to 32W) on GKE + GCS
# Default profile: agent_16k (160 spans/session, 4 KiB req + 12 KiB resp = 16 KiB/span)
WRITERS=1  DRIVERS=1 CONCURRENCY=16  DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=2  DRIVERS=1 CONCURRENCY=32  DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=4  DRIVERS=1 CONCURRENCY=64  DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=8  DRIVERS=1 CONCURRENCY=128 DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=16 DRIVERS=2 CONCURRENCY=128 DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh
WRITERS=32 DRIVERS=5 CONCURRENCY=104 DURATION=60 bash scripts/perf/run_writer_scaling_sweep.sh

# Local regression gate (full-payload session + VARIANT query)
make test-perf PERF_SUITE=session
```
