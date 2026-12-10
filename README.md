<p align="center">
  <a href="https://www.softprobe.ai/thelake">
    <img src="website/assets/logos/thelake.svg" alt="thelake" width="96" height="96" />
  </a>
</p>

<h1 align="center">
  <a href="https://www.softprobe.ai/thelake">thelake</a>
</h1>

<p align="center">
  <a href="https://www.softprobe.ai/thelake">https://www.softprobe.ai/thelake</a>
</p>

> **Open Parquet storage for full-payload AI and application sessions.**
> thelake keeps every trace, span, prompt, tool call, and HTTP body as
> standard Zstd Parquet on your disk, S3, or GCS. About 2.7x compression
> puts retention on object-storage prices, roughly 50x lower than indexed
> APM, so teams can keep 100% of production sessions.

Durable rows live in **Apache Parquet** files. **DuckLake** catalogs them in
PostgreSQL: metadata, snapshots, and the current file list
(`ducklake_data_file`). **DuckDB** is the SQL engine embedded in the thelake
process for ingest and the HTTP API. Writers already scale out across that
Parquet lake — 32 writers sustain 3.65 GB/s into one workspace — because each
writer commits files to object storage and registers them in Postgres.

Spark, Trino, Polars, DataFusion, pyarrow, DuckDB, and the other query
engines teams use with Apache Iceberg open those committed Parquet files
directly. Give the engine the current file list from the DuckLake catalog.
Iceberg-capable engines read the Parquet bytes; snapshot membership stays in
PostgreSQL. Small batches may sit inlined in the catalog (default
`data_inlining_row_limit: 500`) until maintenance flushes them to Parquet.

Flexible attributes are Parquet Variant values, kept in full. Workspace
column promotion adds typed Parquet columns for hot filter and grouping keys
— up to **6.12× faster `GROUP BY`** and **2.16× faster point lookups** —
without dropping the original payload. Promoted columns are ordinary typed
Parquet fields, so external readers prune on them too.

Apache-2.0 Rust runtime for authenticated OTLP ingestion, the DuckLake
catalog, and telemetry search. Softprobe builds hosted products on thelake;
this repository is the open-source engine.

Traditional observability platforms optimize for sampled real-time monitoring
over short incident windows, which forces teams to drop or truncate large
payloads. thelake is built for **end-to-end session tracing with full
payloads**: traces are stored in Zstd-compressed Parquet sorted by
`session_id, timestamp, trace_id` so complete multi-turn AI and web sessions
stay durable, fast to reconstruct, and economical to retain for evaluation,
regression testing, and audit.

Product goals: [`docs/architecture/goals.md`](docs/architecture/goals.md).
Architecture: [`docs/architecture/overview.md`](docs/architecture/overview.md).
Full index: [`docs/README.md`](docs/README.md).

## Performance

Sustained single-workspace full-payload ingestion and session reconstruction on GKE Autopilot + GCS. Each writer flushes Zstd Parquet to object storage and registers the file in PostgreSQL. Realistic LLM/API JSON, `16 KiB` full payload per span, `160` spans / `2.50 MiB` per session, `2.6x-2.9x` Zstd Parquet compression, `100.0%` committed rows, sequential `1W`-`32W` sweep with identical `30s` sustained measurement:

![TheLake Cluster Performance](docs/benchmarks/assets/writer-linear-scaling.png)

| Scale | Sustained Ingest (Raw JSON) | Committed Parquet Flush | Spans / sec | Full Sessions / sec | Parquet Written (`Zstd`) | Full-Session Read (`160` spans, `2.5 MiB`) p50 | Catalog `register_ms` / PG CPU |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1 writer** | **99.6 MB/s** | **99.6 MB/s** | 5,333 | 33.3 | 2.82 GB (`2.62x`) | **229 ms** | 5 ms / 2.3% |
| **4 writers** | **459.1 MB/s** | **444.4 MB/s** | 24,587 | 153.7 | 11.17 GB (`2.87x`) | **159 ms** | 6 ms / 2.4% |
| **8 writers** | **863.7 MB/s** | **829.7 MB/s** | 46,261 | 289.1 | 37.71 GB (`2.95x`) | **283 ms** | 7 ms / 1.7% |
| **16 writers** | **1.83 GB/s** (`114.1 MB/s/W`) | **1.77 GB/s** | 97,760 | 611.0 | 85.59 GB (`2.77x`) | **312 ms** | 8 ms / 2.8% |
| **32 writers** | **3.65 GB/s** (`114.1 MB/s/W`) | **3.54 GB/s** (`110.5 MB/s/W`) | **195,605** | **1,222.5** | **196.37 GB** (`2.71x`) | **396 ms** | **12 ms / 5.7%** |

### Workspace Column Promotion (`Promoted` vs. `VARIANT` SQL)

thelake ingests arbitrary span attributes into Parquet Variant columns with zero upfront schema changes, then lets each workspace promote hot attributes into typed Parquet columns. Those columns are normal Parquet fields: DuckDB and any other Parquet reader can vectorize scans and prune row groups on them. Promotion delivers up to **`6.12x` faster `GROUP BY` aggregations** and **`2.16x` faster point lookups** without discarding original payloads:

![S/M/L Read Scaling and Promoted vs VARIANT SQL](docs/benchmarks/assets/sml-read-scaling.png)

| Cluster Tier | Topology | Warm Read Throughput | Point Lookup (`Promoted` vs. `VARIANT`) | `GROUP BY` Aggregation (`Promoted` vs. `VARIANT`) |
| :--- | :--- | :--- | :--- | :--- |
| **Small** | 1W / 1R (2 vCPU) | 5.09 MB/s | 128.1 ms vs. 167.1 ms (**1.30x faster**) | 70.0 ms vs. 204.5 ms (**2.92x faster**) |
| **Medium** | 4W / 2R (4 vCPU) | 15.82 MB/s (`3.11x`) | 290.6 ms vs. 318.8 ms (**1.10x faster**) | 90.8 ms vs. 268.2 ms (**2.95x faster**) |
| **Large** | 8W / 4R (4 vCPU) | **32.87 MB/s** (`6.45x`) | 1,824.6 ms vs. 3,935.8 ms (**2.16x faster**) | **97.7 ms vs. 597.6 ms (6.12x faster)** |

Full methodology, `1W`-`32W` tables, S/M/L read scaling, promoted-column microbenchmarks, and reproduction scripts: [`docs/benchmarks/report.md`](docs/benchmarks/report.md).

## Architecture

DuckLake is the only durable telemetry backend. The catalog is PostgreSQL in
every environment. Committed data files under `data_path` are Apache Parquet;
temporary ingest files are deleted after the DuckLake transaction. External
Parquet readers, including Apache Iceberg engines, use the current objects
listed in `ducklake_data_file`:

```text
OTLP HTTP/gRPC
  -> workspace-bound runtime
  -> W3C baggage extraction + bounded 2s trace session correlation
  -> Arrow + temporary Parquet
  -> DuckLake transaction
  -> PostgreSQL DuckLake catalog
  -> inlined rows or Parquet under data_path
```

Ingest defaults to flush-through for ready spans (`ingest.flush_interval_seconds: 0`):
resolved spans, recording spans, and orphan spans commit to DuckLake. Non-recording
spans arriving without a session attribute or W3C `baggage` wait up to 2 seconds in
the workspace trace buffer to inherit `sp.session.id` from a sibling span sharing the
same `trace_id` before Arrow and Parquet encoding. Set `flush_interval_seconds` > 0
for optional soft coalesce: OTLP acks as soon as rows are buffered; a background timer
flushes to DuckLake. Acknowledged but unflushed rows live only in memory until commit
(and may be lost on crash or post-ack write failure).

Customer product signals are traces and logs. Optional process self-monitoring
can export OTLP metrics to an external collector; it does not add customer
metric tables.

## Local development

Prerequisites:

- Rust toolchain
- Docker and Docker Compose
- a dynamic DuckDB library (`DUCKDB_DOWNLOAD_LIB=1` lets the build fetch it)

Start MinIO and DuckLake PostgreSQL:

```bash
make setup
```

Build and run checks (cargo cache under `~/.cache/thelake`):

```bash
make doctor
make build
make test          # unit + lightweight
make test-e2e      # needs setup
make ci            # fmt + lint + test + test-e2e
```

Stop local infrastructure:

```bash
make teardown
```

`make ci` is the pre-merge gate. Performance is `make test-perf` (manual /
release).

GitHub Actions (Make-only; cache under `~/.cache/thelake` via
`.github/actions/thelake-cache`):

- `.github/workflows/ci.yml` — on push/PR: `make doctor` → `setup` →
  `check-fmt` / `lint` / `test`, plus separate DuckLake E2E and Explorer UI
  jobs. Local pre-merge gate remains `make setup && make ci` (warm SLO ≤ 18m).
- `.github/workflows/staging.yml` — after `CI` succeeds for a push to `main`,
  publishes the `softprobe/thelake` Docker image with a `staging-<commit SHA>` tag and calls the
  `deployment-k8s` GitOps repo to update the image pins, deploy staging, and
  dispatch and wait for the existing full Blackbox staging E2E in
  `softprobe/dev`.
- `.github/workflows/performance.yml` — **manual** only: `make test-perf`
  (`PERF_SUITE=all|latency|concurrency`, `PERF_TARGET_MS=1000`). Warm SLO ≤ 8m.
- `.github/workflows/release.yml` — on GitHub Release: `make release`
  (`test-perf` + `build-release` + `publish`, `--release`). Warm SLO ≤ 25m.

## Run

```bash
export CONFIG_FILE=config.yaml
export SOFTPROBE_ADMIN_API_KEY=dev-admin
export ASSERTION_HMAC_SECRET=dev-assertion
make run
```

Open the session and trace UI at `http://127.0.0.1:8090/explorer/`. Bind a
workspace with `POST /v1/workspaces` and the admin key, then call `/v1` data
routes with `X-Softprobe-Assertion` for that workspace UUID.

Defaults:

- HTTP: `0.0.0.0:8090`
- OTLP/gRPC traces: `0.0.0.0:4317`
- config file: `config.yaml`

Set `SOFTPROBE_GRPC_DISABLE=1` to disable the gRPC listener.

## Configuration

Canonical example: [`config.yaml`](config.yaml). Full key reference:
[`docs/reference/config.md`](docs/reference/config.md).

```yaml
ducklake:
  metadata_path: "host=localhost port=5432 dbname=ducklake user=ducklake password=ducklake"
  data_path: "./warehouse/ducklake/data/"
  catalog_alias: "softprobe"
  metadata_schema: "softprobe"
  extension_path: "./dist/ducklake.duckdb_extension"
  data_inlining_row_limit: 500
  writer_pool_size: 4
```

Object-store credentials are environment-only (`AWS_*` for `s3://`,
`GCS_HMAC_*` / `GCP_HMAC_*` for `gs://`) — not YAML keys. The DuckLake
catalog DSN in `ducklake.metadata_path` may include a Postgres password.
Common overrides: `CONFIG_FILE`, `PORT`, `SOFTPROBE_LISTEN_ADDR`,
`OTEL_GRPC_PORT`, `SOFTPROBE_AUTH_URL`.

## Main HTTP endpoints

Health: `GET /health`, `GET /ready`, `GET /openapi.json`, `GET /swagger`

Ingest: `POST /v1/traces`, `POST /v1/logs`

Evaluations: `POST /v1/scores`, `GET|POST /v1/score-configs`

Queries:

- `POST /v1/query/sql` (internal/debug)
- `POST /v1/traces/search`, `POST /v1/traces/details`, `GET /v1/traces/{trace_id}`
- `POST /v1/spans/search`, `GET /v1/spans/{span_id}`
- `POST /v1/sessions/search`, `POST /v1/sessions/details`
- `GET /v1/sessions/{session_id}`, `GET /v1/sessions/{session_id}/recording`
- `POST /v1/sessions/summary/rebuild`
- `GET /v1/fields`, `GET /v1/fields/{field}/values`
- `GET /v1/data/ducklake-connection`

Control: `POST /v1/workspaces` (admin), `GET /v1/meta`, `POST /v1/promotions/apply`

Grafana Loki/Tempo routes: [`docs/compat/`](docs/compat/README.md).

`/v1/*` requires bearer auth (`OPTIONS /v1/*` exempt for CORS); workspace
provisioning validates its admin bearer in-handler.

Contracts:

- OpenAPI: [`docs/reference/openapi.yaml`](docs/reference/openapi.yaml) →
  [`GET /openapi.json`](http://localhost:8090/openapi.json) /
  [`GET /swagger`](http://localhost:8090/swagger)
- Instrumentation: [`docs/how-to/instrumentation.md`](docs/how-to/instrumentation.md)
- Web recording: [how-to § recording](docs/how-to/instrumentation.md#web-session-recording-rrweb),
  [SDK guide](docs/sdk/web-session-replay.md)
- Promotion: [`docs/how-to/promotion.md`](docs/how-to/promotion.md)
- Attributes: [`docs/architecture/attribute-storage.md`](docs/architecture/attribute-storage.md)

## Query DuckLake locally

```bash
make duckdb-shell
```

See [`docs/how-to/adhoc-duckdb.md`](docs/how-to/adhoc-duckdb.md).

## Maintenance

thelake schedules DuckLake-native maintenance once per physical DuckLake scope
(shared warehouses are deduped):

- merge adjacent data files;
- expire old snapshots;
- clean old files.

Settings are under `maintenance` (and `async_jobs` for lease TTL/heartbeat) in
`config.yaml`.

## Publish Docker image

`make build-release` builds the Explorer assets, embeds them in the release
binary, and stages the binary and runtime dependencies in `dist/`. The
Dockerfile is packaging-only (`COPY dist/…`); it never runs Node or Cargo.
Cache lives at `~/.cache/thelake`.

Official path: GitHub Release → `.github/workflows/release.yml` → `make release`
(`test-perf` + unconditional `build-release` + `publish` under `--release`).
Images push to public Docker Hub **`softprobe/thelake:<tag>`** (and `:latest`
for non-prerelease). Auth: Actions secret `DOCKER_HUB_PASSWORD` (username
`softprobe`).

Staging path: successful `main` CI -> `.github/workflows/staging.yml` -> Docker
Hub tag `staging-<commit SHA>` for `softprobe/thelake` -> GitOps update in
`deployment-k8s`, rollout, then a workflow dispatch of the existing Blackbox
staging E2E in `softprobe/dev`. The TheLake workflow waits for that exact run to
finish. The Blackbox test suite remains in `products/blackbox/e2e`; TheLake does
not keep a separate staging E2E. The workflow uses its existing `GH_PAT` secret to
dispatch the private `softprobe/dev` workflow. This path does not move `latest`
or require a manual image-pin change.

Merge the `deployment-k8s` GitOps helper and manifest changes before merging
this workflow to `main`; the deploy job checks out those files from
`deployment-k8s` `main`.

PR Actions (`.github/workflows/ci.yml`, dev profile) do not build `dist/`.

Local/emergency image push: `docker login` then
`make build-release && make publish TAG=vX.Y.Z`
(on Mac, `TARGET_PLATFORM=linux/amd64 make build-release` re-enters the same
Make recipe in a linux/amd64 container). `publish` refuses incomplete `dist/`.
Optional BuildKit registry cache (`softprobe/thelake:buildcache`) speeds base
layers only — do not deploy `:buildcache` as a runtime image.

## Website

The open-source landing page is served at `/` by the runtime (same host as the
API). Source: [`website/`](website/). Product URL: https://thelake.softprobe.ai/

Crawl / LLM discovery surface (also embedded):

- [`/robots.txt`](https://thelake.softprobe.ai/robots.txt)
- [`/sitemap.xml`](https://thelake.softprobe.ai/sitemap.xml)
- [`/llms.txt`](https://thelake.softprobe.ai/llms.txt)

## License

Apache-2.0 — see [`License.txt`](License.txt).
