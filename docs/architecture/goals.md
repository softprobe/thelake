# Softprobe Runtime Goals

**Status:** Current

## Product goal

`thelake` is a **storage engine optimized for end-to-end session tracing with
full payloads**. Its single most important goal is to capture and store complete
production AI and application sessions, including every trace, span, prompt,
tool call, and HTTP body, as durable, customer-controlled Apache Parquet.
DuckLake pairs catalog metadata with those Parquet files. DuckDB is the embedded
SQL engine inside the runtime.

Keeping complete session payloads directly queryable with SQL lets engineers
and AI agents reuse production recordings across investigation, evaluation,
regression testing, governance, and continuous-improvement workflows rather than
relying on sampled, short-lived operational telemetry.

## Current technical goals

1. **Complete capture**
   - Accept OTLP **traces and logs** (product signals).
   - Preserve HTTP bodies and business attributes needed for investigation.
   - Avoid sampling in this storage service.

2. **Simple durable storage**
   - Use one DuckLake write and query path.
   - Use PostgreSQL for hosted catalogs and SQLite for the local Blackbox catalog.
   - Ship both catalog adapters through TheLake `main`.
   - Keep non-inlined data in Parquet under a configurable local or
     object-store data path.

3. **Workspace isolation**
   - Bind `workspace_id` before ingest, query, session, or promotion work.
   - Give each provisioned workspace a DuckLake metadata schema and data path
     (or a shared physical scope with row-level `workspace_id`).

4. **SQL accessibility**
   - Query with DuckDB through the attached DuckLake catalog.
   - Support telemetry APIs for common evidence searches.
   - Provide workspace-scoped connection material for local DuckDB clients
     (isolated mode).
   - Keep flushed data as Apache Parquet under `data_path` so Parquet
     readers can open individual files recorded in the DuckLake catalog.

5. **Operational simplicity**
   - Let the OpenTelemetry collector batch upstream.
   - Default flush-through: commit each OTLP request to DuckLake before ack
     (`ingest.flush_interval_seconds: 0`; soft coalesce is optional).
   - Rely on DuckLake for conflict retries, snapshots, data inlining, and file
     management.
   - Run DuckLake-native compaction and retention maintenance.

6. **Schema evolution without parallel storage paths**
   - Keep canonical trace and log schemas in one shared module.
   - Add workspace-scoped nullable columns through promotion manifests
     (`POST /v1/promotions/apply`).
   - Keep `sp.*` as an explicit instrumentation convention; promote only the
     fields a workspace declares.

7. **Query-only observability compatibility**
   - Keep OTLP as the canonical write path for traces and logs.
   - Expose Loki- and Tempo-compatible **query** APIs so existing Grafana
     datasources can read lake evidence without a second write pipeline. See
     [compat/matrix.md](../compat/matrix.md).
   - Product signals are traces and logs. Process self-monitoring metrics are
     exported through OTLP and are not stored as customer telemetry.

8. **Process self-monitoring (operators)**
   - When `self_monitoring.enabled` is true, thelake records process Meter
     instruments and exports them via the standard OTLP metrics exporter
     (`OTEL_EXPORTER_OTLP_*` / `OTEL_EXPORTER_OTLP_METRICS_*`).
   - Process metrics are **not** written into customer or ops DuckLake.

## Non-goals

- Customer OTLP metrics ingest, `metric_*` product tables as a live path,
  Prometheus HTTP API, or PromQL.
- A second durable table format.
- Optional in-process bounded session correlation (`CoalesceBuf`, 2-second hold
  window and 10-minute resolved `trace_id` cache) and optional soft coalesce
  (`ingest.flush_interval_seconds` > 0; default 0 = flush-through for ready spans)
  are allowed; neither is a durable buffer or a rewrite of committed Parquet files.
- Hiding failed commits behind an application retry/fallback path.
- Accepting arbitrary workspace identifiers in already workspace-bound
  operational APIs.

## References

- [Current architecture](overview.md)
- [Workspace identity](workspace-identity.md)
- [Instrumentation guide](../how-to/instrumentation.md)
- [Schema promotion](../how-to/promotion.md)
- [Ad hoc DuckDB/DuckLake queries](../how-to/adhoc-duckdb.md)
- [Compatibility matrix (Loki/Tempo)](../compat/matrix.md)
- [Performance documentation](../perf/README.md)
