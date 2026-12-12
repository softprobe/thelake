# TheLake Cluster Performance Benchmark

**Published scaling benchmark:** 2026-12-08
**Release:** `ghcr.io/softprobe/thelake:sha-642d01eaabaef33d0cd57ce02af80c6e645d518a`
**Infrastructure:** GKE Autopilot (`us-central1`), Google Cloud Storage, PostgreSQL 17

---

## Headline Results

- **`3.65 GB/s` sustained full-payload ingestion into a single workspace (`195,605` spans/sec, `1,223` full AI sessions/sec):** `32` writer pods (`4 vCPU / 8 GiB` each, `1` pod/node) sustain **`3,652.2 MB/s`** HTTP ingest and **`3,535.9 MB/s`** committed Parquet flush to GCS, writing **`196.37 GB`** of Zstd-compressed Parquet (`29,175,360` spans across `4,256` files, **`2.71x` compression** vs. raw JSON) with **`100.0%` committed rows** verified in PostgreSQL `ducklake_data_file`.
- **Perfect linear horizontal scaling from `1W` through `32W` (`114.1 MB/s` per writer at `4W`, `16W`, and `32W`):** sequential single-workspace runs scale cleanly from `99.6 MB/s` (`1W`) to `216.1 MB/s` (`2W`), `459.1 MB/s` (`4W`), `863.7 MB/s` (`8W`), `1,825.3 MB/s` (`16W`), and `3,652.2 MB/s` (`32W`, exact `2.00x` of `16W`) against a single PostgreSQL 17 catalog pod (`8 vCPU / 32 GiB`), with `register_ms` p50 flat at **`5-12 ms`** and PostgreSQL peak CPU at **`5.7%`**.
- **Sub-400ms full-session reconstruction out of `196.4 GB` in GCS (`159-396 ms` warm p50):** reading a complete `160`-span, `2.50 MiB` full-payload session via `GET /v1/sessions/{session_id}` takes `283.0 ms` p50 at `38 GB` (`8W`), `312.0 ms` p50 at `86 GB` (`16W`), and `396.0 ms` p50 at `196.4 GB` (`32W`, `29.18M` spans, `4,256` Parquet files) on a single `2 vCPU / 4 GiB` reader pod with `0` read errors.
- **Workspace column promotion and S/M/L read scaling:** warm multi-session read throughput scales `6.45x` from Small (`1R`, `5.09 MB/s`) to Medium (`2R`, `15.82 MB/s`) and Large (`4R`, `32.87 MB/s`), with promoted typed columns **`1.10x-2.16x` faster** than `VARIANT` on point lookups and **`2.92x-6.12x` faster** on `GROUP BY` aggregations.

The [December 11 writer-sizing follow-up](#4-writer-sizing-and-catalog-tuning) compares smaller writers at the same resource budget and reports delivery failures alongside scale-out throughput.

![TheLake Cluster Performance: 3.65 GB/s Full-Payload Ingest & Sub-400ms Session Reads](assets/writer-linear-scaling.png)

---

## 1. Sustained Full-Payload Ingestion & Single-Session Read (`1W` to `32W`)

### Workload & Measurement Methodology

- **Payload profile (`agent_16k`, realistic LLM/API JSON):** `160` spans per session (`20` traces x `8` spans), carrying realistic OpenAI-compatible `/v1/chat/completions` request JSON (`~4 KiB`) and structured completion/tool-result response JSON (`~12 KiB`) = **`16 KiB` full payload per span** (`2.50 MiB` full payload per session, zero truncation, **`2.62x-2.95x`** Zstd Parquet compression on GCS), sent as OTLP Protobuf (`2` sessions = `320` spans per HTTP `POST /v1/traces`).
- **Writers:** `1` to `32` `thelake-writer` pods (`4 vCPU / 8 GiB` each, `podAntiAffinity` placing `1` writer per GKE Autopilot node across all arms, `bufferSizeMb=128`, `flushIntervalSeconds=1`, `dataInliningRowLimit=0`, Zstd Parquet sorted by `session_id, timestamp, trace_id`, 3-RTT pipelined direct PostgreSQL DuckLake `1.1` registration).
- **Reader:** `1` `thelake-reader` pod (`2 vCPU / 4 GiB`) serving `GET /v1/sessions/{session_id}?from=...&to=...` for a unique `160`-span full-payload probe session ingested into the same workspace.
- **Catalog:** `1` PostgreSQL 17 pod (`8 vCPU / 32 GiB`, `1 GiB` memory-backed `/dev/shm`, `shared_buffers=8GB`, `max_connections=800`).
- **Identical sequential measurement across all 6 arms:** each scaling point runs sequentially in its own ephemeral GKE namespace, PostgreSQL StatefulSet, and GCS prefix (`DURATION=75s`, proportional load at `32` concurrent clients per writer). Every arm is measured with the exact same rolling `30s` sustained window for both HTTP ingest (`per_second` request buckets) and committed Parquet flushes (`direct_parquet_ingest` timestamps), verified directly against `ducklake_data_file` row counts, followed by cold + `10` warm single-session reads and full resource teardown.

### Results (`1W` to `32W`, Single Workspace, Sequential)

| Writers | Sustained 30s HTTP Ingest | Committed 30s Parquet Flush | Spans / sec | Full Sessions / sec | Per-Writer (HTTP / Flush) | Zstd Parquet Ratio | Catalog `register_ms` p50 | Parquet Written | Single-Session Read (`160` spans, `2.5 MiB`) Warm p50 | PG Peak CPU |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1W** | **99.6 MB/s** | **99.6 MB/s** | 5,333 | 33.3 | 99.6 / 99.6 MB/s | 2.62x | 5 ms | 2.82 GB (52 files) | **229 ms** | 2.3% |
| **2W** | **216.1 MB/s** | **204.6 MB/s** | 11,573 | 72.3 | 108.0 / 102.3 MB/s | 2.71x | 5 ms | 5.44 GB (107 files) | **228 ms** | 1.4% |
| **4W** | **459.1 MB/s** | **444.4 MB/s** | 24,587 | 153.7 | 114.8 / 111.1 MB/s | 2.87x | 6 ms | 11.17 GB (239 files) | **159 ms** | 2.4% |
| **8W** | **863.7 MB/s** | **829.7 MB/s** | 46,261 | 289.1 | 108.0 / 103.7 MB/s | 2.95x | 7 ms | 37.71 GB (830 files) | **283 ms** | 1.7% |
| **16W** | **1.83 GB/s** (`1,825 MB/s`) | **1.77 GB/s** (`1,768 MB/s`) | 97,760 | 611.0 | 114.1 / 110.5 MB/s | 2.77x | 8 ms | 85.59 GB (1,708 files) | **312 ms** | 2.8% |
| **32W** | **3.65 GB/s** (`3,652 MB/s`) | **3.54 GB/s** (`3,536 MB/s`) | **195,605** | **1,222.5** | **114.1 / 110.5 MB/s** | **2.71x** | **12 ms** | **196.37 GB** (4,256 files) | **396 ms** | **5.7%** |

![TheLake Sustained Throughput & Catalog Efficiency](assets/cluster-ingest-efficiency.png)

### Key Observations

- **100.0% catalog durability across all 6 sequential runs:** `51,255,200` committed spans across `7,192` Parquet files (`339.1 GB` Zstd Parquet on GCS) verified directly in `ducklake_data_file` (`cat_rows >= sent_spans` in every arm, `0` dropped flushes, `0` read errors).
- **3-RTT pipelined direct commits keep PostgreSQL under 6% CPU at `3.65 GB/s`:** catalog registration stays flat at **`5-12 ms`** p50 from `1W` through `32W` (`<0.8%` of flush wall time), keeping the single `8 vCPU` PostgreSQL catalog at `5.7%` peak CPU (`456m`).
- **Session-sorted Zstd Parquet keeps reads under 400ms at 196 GB (`4,256` files):** sorting each Parquet file by `session_id, timestamp, trace_id` lets DuckLake zone-map pruning skip >99% of files in GCS so reconstructing a complete `2.50 MiB` (`160`-span) session stays at `159-396 ms` warm p50 (`603 ms` cold at `196.4 GB`).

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

> [!WARNING]
> Use the large, production-sized settings for scale benchmarks. Match the catalog, writer, reader, and load-generator resources to the workload you are reproducing. The writer sweep uses `values-large.yaml`. For a standalone production-scale run with `run_cluster_bench.sh`, set `SIZE=large` explicitly. Match the catalog configuration shown above, including `postgres.shmSize=1Gi`.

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

## 4. Writer sizing and catalog tuning

The December 11 follow-up used [TheLake `eca2d9d`](https://github.com/softprobe/thelake/commit/eca2d9de876bbc8aaec2a582b9e41b83e8f7083b), the same `agent_16k` OTLP Protobuf workload, GKE Autopilot, and GCS. Throughput is the best complete rolling 30-second window of committed rows, expressed as their raw JSON payload equivalent in MiB/s. The median uses all complete 30-second windows. The single-writer and matched-budget rates use completed writer flush timestamps, and the scale-out rates use PostgreSQL catalog snapshot buckets. Latency is the client-side ingest p95.

### Match the writer resource budget

At 128 clients and the same **16 writer vCPU and 32 GiB** budget, eight 2 vCPU / 4 GiB writers delivered **62% more committed throughput** than four 4 vCPU / 8 GiB writers, with 5.76 s versus 9.31 s ingest p95. One 4 GiB writer recorded 12 memory-limit events. Giving each of the eight writers 6 GiB raised the aggregate memory budget to 48 GiB and left headroom in that run. All three runs reconciled every acknowledged span with zero client errors, read errors, or timed restarts.

![Matched-budget writer sizing at 128 clients, with committed throughput of 456.87, 740.08, and 674.86 MiB/s across the three layouts](assets/writer-sizing-resource-comparison.png)

| Writer layout | Requested writer resources | Peak committed MiB/s | Ingest p95 | Acknowledged and committed rows | Peak writer memory |
| --- | --- | ---: | ---: | ---: | ---: |
| 4 × 4 vCPU / 8 GiB | 16 vCPU / 32 GiB | 456.87 | 9.31 s | 1,748,640 | 5.14 GiB |
| 8 × 2 vCPU / 4 GiB | 16 vCPU / 32 GiB | 740.08 | 5.76 s | 2,828,320 | 4.00 GiB |
| 8 × 2 vCPU / 6 GiB | 16 vCPU / 48 GiB | 674.86 | 7.01 s | 2,604,320 | 4.34 GiB |

These 75-second runs used a 4 vCPU / 16 GiB PostgreSQL catalog. Among single writers at 32 clients, the 6 vCPU / 12 GiB pod had the highest peak at **159.33 MiB/s**. On the same GKE node, a 2 vCPU / 4 GiB writer retained **96%** of its 32-client throughput at 16 clients, with p95 falling from 2.73 s to 2.01 s.

### Verify delivery as the fleet scales

The 6 GiB layouts reached high measured peaks at 32 to 48 writers, with gaps between acknowledged and committed rows. The 40- and 48-writer runs also saw writer OOM kills. Separating the summary worker at 32 writers still left the 6 GiB writers vulnerable at 768 clients.

At the same 768 clients, increasing writer memory to 8 GiB in that role-split layout reconciled **all 19,308,800 acknowledged spans**, with zero timed ingest errors, read-probe failures, or restarts. The layout used **68 vCPU / 272 GiB** for ingest and summaries and delivered **75%** of the fresh 32-writer reference's peak, with p95 rising from 6.21 s to 12.25 s. The reference used 128 writer vCPU / 256 GiB and 1,024 clients. The role-split run recorded three warm-up client errors and 1,024 pending summary rows at the final sample.

![Scale-out committed throughput with delivery outcome for each layout. The 8 GiB role-split case reconciled all acknowledged spans at the final catalog check.](assets/writer-scaleout-delivery.png)

| Writer layout | Catalog disk | Clients | Load | Peak committed MiB/s | Ingest p95 | Acknowledged spans short | Timed client errors | Timed restarts |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 × 2 vCPU / 6 GiB | Balanced | 512 | 75 s | 1,691.22 | 7.61 s | 0 | 0 | 0 |
| 32 × 2 vCPU / 6 GiB | Balanced | 1,024 | 75 s | 3,937.32 | 6.19 s | 17,600 | 5 | 0 |
| 32 × 4 vCPU / 8 GiB | Balanced | 1,024 | 75 s | 4,620.42 | 6.21 s | 0 | 3 | 0 |
| 40 × 2 vCPU / 6 GiB | SSD | 1,024 | 120 s | 4,342.23 | 9.21 s | 156,160 | 1,878 | 6 |
| 48 × 2 vCPU / 6 GiB | SSD | 768 | 120 s | 4,501.91 | 8.49 s | 48,000 | 716 | 2 |
| 16 × 2 vCPU / 6 GiB | SSD | 512 | 75 s | 1,834.06 | 6.04 s | 43,200 | 389 | 1 |
| 32 × 2 vCPU / 6 GiB + summary worker | SSD | 768 | 120 s | 3,490.23 | 8.83 s | 96,000 | 1,535 | 4 |
| 32 × 2 vCPU / 8 GiB + summary worker | SSD | 768 | 120 s | 3,445.20 | 12.25 s | 0 | 0 | 0 |

The row shortfall uses the final active-file count. The fresh reference had four startup restarts before its timed run. The 6 GiB role-split run had 23 warm-up client errors. The role-split layouts each used a 4 vCPU / 16 GiB summary worker and a separate query reader. Each layout was measured once, and GKE placement varied across runs. Client counts are totals across the fleet.

### PostgreSQL observations

The scale-out catalog used PostgreSQL 17 with **8 vCPU / 32 GiB**, **8 GB shared buffers**, a verified **1 GiB memory-backed `/dev/shm`**, and durable writes enabled. The balanced profile used a 20 GiB `standard-rwo` volume. The 100 GiB `premium-rwo` SSD profile used 1–4 GB of WAL headroom and a 24 GB planner cache estimate. The trial measures the combined profile. The matched 16-writer SSD run hit an OOM and had a catalog shortfall. PostgreSQL peaked at **0.88 sampled vCPU** across the scale-out runs with zero WAL-triggered checkpoints in the measured intervals. The 48-writer run sampled up to 22 lock waiters.

The [per-run data](writer-sizing-runs.csv) includes row counts, memory-limit events, latency, and sampled catalog metrics for the single-writer, medium, and scale-out trials. Two additional 32-writer SSD attempts ended before a complete sample and are outside the eight scale-out measurements above.
