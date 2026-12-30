#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==2.0.1", "psycopg[binary]>=3.1", "pyyaml>=6"]
# ///
"""Offline, additive telemetry.v1 copy. See docs/how-to/telemetry-v1-migration.md."""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

import duckdb
import migrate_lakehouse as ml
import psycopg
import yaml

# Legacy promotion columns carry caller-supplied data, never proof of authorization.
# Include the retired nullable record_deleted column in the check.
RECORDING = {
    "record_category",
    "record_operation",
    "record_id",
    "record_environment",
    "record_version",
    "record_creation_time",
    "mocker_id",
    "record_replay_id",
    "record_transaction_id",
    "record_expiration_time",
    "update_time",
    "record_ghost",
    "record_deleted",
}


def validate(cfg):
    if any(
        (
            cfg.src_auto_migrate,
            cfg.clone_src_schema,
            cfg.allow_live_src_auto_migrate,
            cfg.allow_missing_dst_cols,
            cfg.skip_data,
            cfg.skip_pg,
            cfg.since,
            cfg.until,
            cfg.ducklake_extension,
        )
    ):
        raise ValueError("telemetry.v1 requires a full copy with signed extensions and no overrides")
    for name in (cfg.src_schema, cfg.dst_schema):
        if len(ml.validate_pg_ident(name)) > 63 or name != name.lower():
            raise ValueError("expected lowercase PostgreSQL schema identifiers up to 63 bytes")
    if cfg.src_schema == cfg.dst_schema:
        raise ValueError("source and destination schemas must differ")
    paths = []
    for path in (cfg.src_data_path, cfg.dst_data_path):
        uri = urlsplit(path)
        if (
            uri.scheme not in ("", "gs", "s3")
            or uri.query
            or uri.fragment
            or ".." in Path(uri.path).parts
        ):
            raise ValueError("invalid warehouse path")
        location = Path(uri.path).resolve() if not uri.scheme else Path(uri.path)
        paths.append((uri.netloc, location))
    (a, src), (b, dst) = paths
    if a == b and (src.is_relative_to(dst) or dst.is_relative_to(src)):
        raise ValueError("source and destination warehouse paths overlap")


def check_scope(pg, schema, path, expected_marker):
    tables = {r[0] for r in pg.execute(ml.load_sql("pg_list_tables.sql"), [schema])}
    if (
        not {
            "physical_scope",
            "workspace_scope_binding",
            "promotion_specs",
            "session_summary_dirty",
            "ducklake_metadata",
        }
        <= tables
    ):
        raise ValueError(f"{schema} must be initialized by the corresponding runtime")
    rows = pg.execute(ml.load_sql("pg_v1_scope.sql", schema=schema), [schema, path]).fetchall()
    if len(rows) != 1 or not rows[0][2]:
        raise ValueError(f"{schema} physical scope does not match the requested warehouse")
    marker = None
    if "softprobe_catalog_metadata" in tables:
        marker = pg.execute(ml.load_sql("pg_v1_marker.sql", schema=schema)).fetchone()
    if marker != expected_marker:
        raise ValueError(f"{schema} has an incompatible schema marker")
    return rows[0][:2]


def promotion_columns(raw):
    manifest = yaml.safe_load(raw)
    if manifest["target"] != {"kind": "telemetry_columns", "tables": ["traces"]}:
        raise ValueError("expected a traces-only promotion")
    columns = manifest["columns"]
    result = {column["name"]: column for column in columns}
    if len({name.lower() for name in result}) != len(columns):
        raise ValueError("duplicate promotion columns")
    return result


def active_promotions(pg, schema):
    manifests = pg.execute(ml.load_sql("pg_v1_active.sql", schema=schema)).fetchall()
    if len(manifests) != 1 or manifests[0][:2] != ("telemetry_columns", "traces"):
        raise ValueError("expected one active Blackbox traces promotion")
    return promotion_columns(manifests[0][2])


def control(pg, cfg, scope_id, *, write=False, verify=False):
    schemas = {"src_schema": cfg.src_schema, "dst_schema": cfg.dst_schema}
    if not pg.execute(ml.load_sql("pg_v1_clean_destination.sql", **schemas)).fetchone()[0]:
        raise ValueError("destination contains stale derived data or is already serving traffic")
    expected = active_promotions(pg, cfg.src_schema)
    expected["db_operation"] = {
        "name": "db_operation",
        "type": "string",
        "nullable": True,
        "source": {"from": "attribute", "key": "db.operation.name"},
    }
    actual = active_promotions(pg, cfg.dst_schema)
    # On a fresh catalog the native reducer can merge its hot-attribute
    # manifest into the runtime promotion. Both tables already own this field.
    if "session_attr_id" in actual and "session_attr_id" not in expected:
        expected["session_attr_id"] = {
            "name": "session_attr_id",
            "type": "string",
            "nullable": True,
            "source": {"from": "attribute", "key": "sp.session.id"},
        }
    if expected != actual:
        raise ValueError("initialize the target with compatible active v1 promotions")
    if write:
        pg.execute(ml.load_sql("pg_v1_bind.sql", **schemas), [scope_id])
        pg.execute(ml.load_sql("pg_v1_archive_promotions.sql", **schemas))
    for table, params in (("bindings", [scope_id]), ("promotions", [])):
        count, invalid, missing, conflict = pg.execute(
            ml.load_sql(f"pg_v1_{table}.sql", **schemas), params or None
        ).fetchone()
        if table == "bindings" and not count:
            raise ValueError("source has no workspace bindings")
        if invalid or conflict or ((write or verify) and missing):
            raise ValueError(
                f"unsafe {table}: invalid={invalid}, conflicts={conflict}, missing={missing}"
            )
        print(f"{table} rows={count} missing={missing}", flush=True)
    return expected.keys()


def open_lake(duck, cfg, schema, path, alias, readonly):
    options = [
        f"METADATA_SCHEMA '{schema}'",
        f"META_SCHEMA '{schema}'",
        f"DATA_PATH '{ml.escape_sql_literal(path)}'",
        "CREATE_IF_NOT_EXISTS false",
    ]
    if readonly:
        options.append("READ_ONLY")
    duck.execute(
        ml.load_sql(
            "duckdb_attach_lake.sql",
            alias=alias,
            dsn=ml.escape_sql_literal(cfg.pg_dsn),
            options=", ".join(options),
        )
    )
    found = set(duck.execute(ml.load_sql("duckdb_v1_tables.sql"), [alias]).fetchall())
    if found != {(schema, table) for table in ml.TELEMETRY_TABLES}:
        raise ValueError(f"{schema} must contain exactly the four telemetry tables")
    return f"{alias}.{schema}"


def plan(duck, src, dst, table, promotions):
    def columns(db):
        details = duck.execute(ml.load_sql("duckdb_describe_table.sql", db=db, table=table)).fetchall()
        return {ml.validate_pg_ident(row[0]): row[1:3] for row in details}

    source, target = columns(src), columns(dst)
    if source.get("timestamp") != ("TIMESTAMP_NS", "NO"):
        raise ValueError(f"{table} requires TIMESTAMP_NS NOT NULL")
    if table == "traces":
        if "ingest_provenance" in source or target.pop("ingest_provenance", None) != ("VARCHAR", "NO"):
            raise ValueError("expected legacy traces and a v1 destination with non-null provenance")
        if not promotions <= target.keys():
            raise ValueError("missing destination promoted columns")
        recording = RECORDING.intersection(source)
        if recording:
            populated = " OR ".join(f'"{col}" IS NOT NULL' for col in sorted(recording))
            count = duck.execute(
                ml.load_sql("duckdb_v1_recordings.sql", db=src, populated=populated)
            ).fetchone()[0]
            print(f"recording_columns={len(recording)} populated_rows={count}", flush=True)
            if count:
                raise ValueError("recording rows require independent trusted provenance")
    new_column = table == "traces" and "db_operation" not in source and "db_operation" in target
    if new_column and target.pop("db_operation") != ("VARCHAR", "YES"):
        raise ValueError("expected nullable db_operation VARCHAR")
    if any(source.get(col) != spec for col, spec in target.items()):
        raise ValueError(f"{table} source and destination column definitions differ")
    additions = {}
    for col in source.keys() - target.keys():
        typ, nullable = source[col]
        if (table, col, typ, nullable) != ("traces", "record_deleted", "BOOLEAN", "YES"):
            raise ValueError(f"unsupported missing destination column in {table}")
        additions[col] = typ
    return list(source), additions, new_column


def days(pg, duck, db, workspaces):
    schema = db.split(".")[1]
    counts = dict(pg.execute(ml.load_sql("pg_v1_counts.sql", schema=schema)))
    days_by_table = {}
    for table in ml.TELEMETRY_TABLES:
        days_by_table[table] = Counter()
        for day, workspace, count in duck.execute(
            ml.load_sql("duckdb_v1_days.sql", db=db, table=table)
        ).fetchall():
            if workspace not in workspaces:
                raise ValueError(f"{table} contains rows without a source workspace binding")
            days_by_table[table][day] += count
        if sum(days_by_table[table].values()) != counts[table]:
            raise ValueError(
                f"{table} bounded rows differ from catalog count; check timestamps and writers"
            )
    return days_by_table


def copy_day(duck, src, dst, table, columns, day, nsrc, ndst, dry_run, new_column):
    start, end = ml.day_window_bounds(day)
    window = {"table": table, "start_ts": start, "end_ts": end}
    projection = ", ".join(f'"{col}"' for col in columns)
    target = projection
    if table == "traces":
        projection += ", 'OBSERVATION' AS ingest_provenance"
        target += ", ingest_provenance"
        if new_column:
            projection += ", NULL::VARCHAR AS db_operation"
            target += ", db_operation"
    source = ml.load_sql("duckdb_v1_rows.sql", db=src, columns=projection, **window)
    destination = ml.load_sql("duckdb_v1_rows.sql", db=dst, columns=target, **window)
    extra = ml.load_sql("duckdb_v1_extra.sql", source=source, destination=destination)
    if ndst and (ndst > nsrc or duck.execute(extra).fetchone()[0]):
        raise ValueError(f"{table} {day} has unexpected destination rows")
    if not dry_run and ndst < nsrc:
        duck.begin()
        try:
            duck.execute(
                ml.load_sql(
                    "duckdb_v1_append.sql",
                    db=dst,
                    table=table,
                    columns=target,
                    source=source,
                    destination=destination,
                )
            )
            duck.commit()
        except Exception:
            duck.rollback()
            raise
        ndst = duck.execute(
            ml.load_sql("duckdb_v1_rows.sql", db=dst, columns="count(*)", **window)
        ).fetchone()[0]
        if ndst != nsrc or duck.execute(extra).fetchone()[0]:
            raise ValueError(f"{table} {day} failed persisted destination verification")
    print(f"{table} {day} source={nsrc} destination={ndst} missing={nsrc - ndst}", flush=True)
    return nsrc - ndst


def queue_summaries(pg, duck, cfg, dst, trace_days):
    verify = ml.load_sql("pg_v1_verify_dirty.sql", dst_schema=cfg.dst_schema)
    upsert = ml.load_sql("pg_v1_dirty.sql", dst_schema=cfg.dst_schema)
    for day in trace_days:
        start, end = ml.day_window_bounds(day)
        cursor = duck.execute(ml.load_sql("duckdb_v1_sessions.sql", db=dst, start_ts=start, end_ts=end))
        while rows := cursor.fetchmany(4096):
            params = [list(values) for values in zip(*rows)]
            if not cfg.dry_run:
                pg.execute(upsert, params)
            if pg.execute(verify, params).fetchone()[0]:
                raise ValueError("session summary work queue incomplete")


def migrate(cfg: ml.MigrationConfig, *, verify=False) -> dict[str, int]:
    validate(cfg)
    if verify and not cfg.dry_run:
        raise ValueError("verification requires a read-only connection")
    with (
        psycopg.connect(cfg.pg_dsn) as pg,
        duckdb.connect(
            ":memory:",
            config={"threads": cfg.threads, "memory_limit": cfg.memory_limit},
        ) as duck,
    ):
        pg.read_only = cfg.dry_run
        _, src_alias = check_scope(pg, cfg.src_schema, cfg.src_data_path, None)
        scope_id, dst_alias = check_scope(pg, cfg.dst_schema, cfg.dst_data_path, ("telemetry.v1",))
        if src_alias != dst_alias:
            raise ValueError("source and destination catalog aliases differ")
        if not pg.execute(ml.load_sql("pg_v1_lock.sql"), [cfg.dst_schema]).fetchone()[0]:
            raise ValueError("another job is migrating this destination")
        snapshot = ml.load_sql("pg_v1_snapshot.sql", schema=cfg.src_schema)
        before = pg.execute(snapshot).fetchone()
        promotions = control(pg, cfg, scope_id, verify=verify)
        bindings = ml.load_sql("pg_v1_workspaces.sql", schema=cfg.src_schema)
        workspaces = {row[0] for row in pg.execute(bindings)}
        duck.execute("LOAD ducklake")
        ml._configure_object_store(duck, cfg.src_data_path)
        src = open_lake(duck, cfg, cfg.src_schema, cfg.src_data_path, "src_lake", True)
        dst = open_lake(duck, cfg, cfg.dst_schema, cfg.dst_data_path, "dst_lake", cfg.dry_run)
        plans = {table: plan(duck, src, dst, table, promotions) for table in ml.TELEMETRY_TABLES}
        source_days = days(pg, duck, src, workspaces)
        target_days = days(pg, duck, dst, workspaces)
        if not source_days["traces"]:
            raise ValueError("source traces unexpectedly empty")
        missing = {}
        for table, (columns, additions, new_column) in plans.items():
            source, target = source_days[table], target_days[table]
            print(
                f"{table} source={sum(source.values())} destination={sum(target.values())} "
                f"add_columns={len(additions)}",
                flush=True,
            )
            if additions and target:
                raise ValueError(f"{table} destination missing columns on existing rows")
            if not cfg.dry_run:
                for col, typ in sorted(additions.items()):
                    duck.execute(ml.load_sql("duckdb_v1_column.sql", db=dst, column=col, type=typ))
            missing[table] = sum(
                copy_day(
                    duck,
                    src,
                    dst,
                    table,
                    columns,
                    day,
                    source.get(day, 0),
                    target.get(day, 0),
                    cfg.dry_run,
                    new_column,
                )
                for day in sorted(source.keys() | target.keys())
            )
        if not cfg.dry_run:
            control(pg, cfg, scope_id, write=True)
        if verify and any(missing.values()):
            raise ValueError("destination data incomplete")
        if not cfg.dry_run or verify:
            queue_summaries(pg, duck, cfg, dst, source_days["traces"])
        if verify:
            control(pg, cfg, scope_id, verify=True)
        if before != pg.execute(snapshot).fetchone():
            raise ValueError("source snapshot changed; fence writers and repeat reconciliation")
        return missing


if __name__ == "__main__":
    try:
        parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
        parser.add_argument("--verify-only", action="store_true")
        args, rest = parser.parse_known_args()
        if "--help" in rest or "-h" in rest:
            print(
                "For the final read-only parity gate, use --verify-only. This also checks the summary queue."
            )
        if args.verify_only:
            rest.append("--dry-run")
        print(f"missing_rows={migrate(ml.parse_args(rest), verify=args.verify_only)}")
    except ValueError as error:
        sys.exit(str(error))
    except (duckdb.Error, psycopg.Error, yaml.YAMLError, KeyError, TypeError, OSError) as error:
        # DSNs, HMAC values and row data may occur in raw driver messages.
        sys.exit(f"Migration stopped ({type(error).__name__}). Check the private job configuration.")
