# Migrate a shared PostgreSQL DuckLake catalog to telemetry.v1

Use a blue/green copy for a catalog that predates the physical
`traces.ingest_provenance` column. The ordinary lakehouse copy tool cannot
supply this required column. A DuckLake metadata version upgrade alone cannot
supply it either.

## Prepare a private destination

1. Inventory the source, back up the PostgreSQL metadata schema and protect its
   object prefix. Retain both throughout verification and rollback. Pause
   destructive maintenance and workspace deletions for the copy.
2. Initialize a **new** PostgreSQL schema and a disjoint, empty warehouse
   prefix with the target Blackbox runtime, the real in-cluster DSN and the
   same catalog alias. Keep traffic and self-monitoring off. The runtime must
   create the four tables and publish its own `telemetry.v1` marker. Stop
   that instance before running the copy. Never set the marker manually.

   For Blackbox, use an isolated, network-private `serve --roles ingest`
   bootstrap with `AUTH_MODE=local`, an existing active source UUID for
   `LOCAL_WORKSPACE_ID` and the released combined traces promotion.
   Prevent gateway fallback to the live PostgreSQL database by setting
   `GATEWAY_DATABASE_URL=sqlite::memory:`. Keep the workspace schema
   isolated and omit `AREX_DATABASE_URL`. Allow no external access. Disable
   maintenance and the summary reducer. Require one active destination
   promotion with the original selectors, types and nullability plus
   `db_operation`. Its physical column must be nullable. The runtime may
   include the native `session_attr_id` selector for `sp.session.id`. A non-empty
   destination cache or an additional workspace blocks migration.
3. Use DuckDB 2.0.1 with the matching signed DuckLake, PostgreSQL and
   HTTPFS extensions for this target. Supply
   `DUCKLAKE_METADATA_PATH` and, for GCS, `GCS_HMAC_ACCESS_KEY_ID` and
   `GCS_HMAC_SECRET` via the existing secret bindings. Keep secrets out of
   arguments, terminal output and job logs. Run the job where it can reach
   PostgreSQL and the object store with sufficient scratch space for spilled
   DuckDB partitions.

## Rehearse and copy

The following example uses versioned schema and prefix names. Confirm the
resolved paths against both physical scopes before proceeding.

```sh
uv run scripts/migrate_telemetry_v1.py \
  --env staging --src-version v0.1.34 --dst-version v1.0.0 --dry-run
```

Check the table inventories, workspace counts and the counts for every
partition. Resolve any incompatibility before using the same invocation
without `--dry-run`. This tool does not upgrade the source catalog, drop
schemas, rewrite existing rows or alter the startup checks.

The job checks the finite UTC range from 1970-01-01 inclusive through
2262-01-01 exclusive against PostgreSQL catalog totals. Out-of-range data,
unbound workspaces and populated recording-only columns block migration.
It preserves workspace lifecycle states, including deleted bindings. It
archives superseded promotion specifications as inactive and retains the
target's active v1 manifest. The retired nullable `record_deleted` column is
added only on the empty target if needed. The new `db_operation` column stays
null for historical rows.

The job projects every source column by name and supplies `OBSERVATION` for
legacy spans. Attributes, tags and promoted fields cannot prove that an
authenticated recording endpoint accepted a span. The job never grants
`AUTHORIZED_RECORDING` based on those values. Preserve the old catalog if
an unsupported promotion or a conflicting schema requires separate review.

Each pass compares bounded partitions including duplicate rows, inserts only
missing rows, and verifies the persisted destination. A retry checks completed
partitions again so delayed events from older days can be included. A
destination-only row blocks cutover. The destination must remain private
through the last pass. Each DuckLake partition commits independently.
If the source snapshot changes during a copy, repeat after fencing writers.
If source updates, deletion or conflicting recording evidence makes the
candidate incompatible, retain both generations and rehearse again against
a new private destination once the discrepancy is resolved.

Legacy summaries and tag indexes can contain data excluded by v1 visibility
and payload policy. Keep those derived caches on the source. The migration
queues workspace/session time ranges for the native v1 reducer. Tag discovery
warms from new ingestion. Raw attributes and events remain in DuckLake.

## Verify and cut over

1. Drain and fence source writers. Repeat the dry run and copy across all
   days to include late data. With both writers stopped, replace `--dry-run`
   with `--verify-only`. Require exit code zero. This read-only gate checks
   exact row multisets including payloads, workspace lifecycle states,
   promotions and the queued time range for each active session.
2. Boot the private target with the normal startup checks. Confirm readiness,
   completion of the summary queue, and representative workspace-scoped
   session, trace, log and score queries. Check that protected payloads and replay rows stay
   hidden. Verify the old catalog and object prefix remained intact.
3. Switch the application to the verified target schema and prefix together.
   Confirm readiness and fresh ingest/query evidence before reopening traffic.
   Before new writes, roll back by restoring the original image, schema and
   prefix together. After new writes, fence both sides, retain both generations
   and reconcile new data before any reverse cutover. Never overwrite the
   active destination with an old source window.

## Local rehearsal

Run `uv run scripts/test_migrate_telemetry_v1.py` for disposable PostgreSQL,
DuckLake and local Parquet fixtures. This uses a private temporary database
and exercises reconciliation, blocked cutovers and read-only verification.
