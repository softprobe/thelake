#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = ["duckdb==2.0.1", "pgserver==0.1.4", "psycopg[binary]>=3.1", "pytest", "pyyaml>=6"]
# ///
"""Rehearse the real PostgreSQL + DuckLake migration in disposable local storage."""

import sys
import tempfile
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import duckdb
import pgserver
import psycopg
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import migrate_lakehouse as ml
import migrate_telemetry_v1 as v1

SCHEMA = ml.SQL_DIR.parents[1] / "src/sql/schema"


@contextmanager
def catalog(cfg, schema):
    path = cfg.src_data_path if schema == "blue" else cfg.dst_data_path
    with duckdb.connect(":memory:") as conn:
        conn.execute("LOAD ducklake")
        conn.execute(
            ml.load_sql(
                "duckdb_attach_lake.sql",
                alias="lake",
                dsn=cfg.pg_dsn,
                options=f"METADATA_SCHEMA '{schema}', META_SCHEMA '{schema}', DATA_PATH '{path}', DATA_INLINING_ROW_LIMIT 0",
            )
        )
        yield conn


@pytest.fixture
def local_db():
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        root = Path(directory)
        server = pgserver.get_server(root / "pg")
        try:
            cfg = ml.MigrationConfig(
                pg_dsn=server.get_uri(),
                src_schema="blue",
                dst_schema="green",
                src_data_path=f"{root}/blue/",
                dst_data_path=f"{root}/green/",
                migration_id="test",
            )
            with psycopg.connect(cfg.pg_dsn) as pg:
                for schema, path in [("blue", cfg.src_data_path), ("green", cfg.dst_data_path)]:
                    for ddl in (
                        "runtime_control",
                        "session_summary_shared",
                        "tag_index",
                        "catalog_metadata",
                        "promotion_specs",
                    ):
                        pg.execute(
                            (SCHEMA / f"{ddl}.sql")
                            .read_text()
                            .replace("{{schema}}", schema)
                            .replace(
                                "{{qualified_table}}",
                                f"{schema}.{'softprobe_catalog_metadata' if ddl == 'catalog_metadata' else ddl}",
                            )
                            .replace("{{spec_id_constraint}}", " PRIMARY KEY")
                        )
                    pg.execute(ml.load_sql("test_v1_pg.sql", schema=schema), [cfg.pg_dsn, path])
                pg.execute(ml.load_sql("test_v1_seed_pg.sql"))
            for schema in ("blue", "green"):
                with catalog(cfg, schema) as duck:
                    duck.execute(ml.load_sql("test_v1_schema.sql", schema=schema))
                    for table in ml.TELEMETRY_TABLES:
                        ddl = (
                            (SCHEMA / f"{table}.sql")
                            .read_text()
                            .replace(f" {table} (", f" lake.{schema}.{table} (")
                        )
                        if schema == "blue":
                            ddl = ddl.replace("    ingest_provenance VARCHAR NOT NULL,\n", "")
                        duck.execute(ddl)
                    duck.execute(ml.load_sql("test_v1_promotions.sql", schema=schema))
                    name, typ = (
                        ("record_deleted", "BOOLEAN")
                        if schema == "blue"
                        else ("db_operation", "VARCHAR")
                    )
                    duck.execute(
                        ml.load_sql("duckdb_v1_column.sql", db=f"lake.{schema}", column=name, type=typ)
                    )
                    if schema == "blue":
                        duck.execute(ml.load_sql("test_v1_seed_data.sql"))
            yield cfg
        finally:
            server.cleanup()


def state(cfg):
    with psycopg.connect(cfg.pg_dsn) as conn:
        return conn.execute(ml.load_sql("test_v1_verify_pg.sql")).fetchone()


def test_copy_and_reconcile_real_catalog(local_db):
    cfg = local_db
    initial = state(cfg)
    with pytest.raises(ValueError, match="unsafe bindings"):
        v1.migrate(replace(cfg, dry_run=True), verify=True)
    assert v1.migrate(replace(cfg, dry_run=True)) == {
        "traces": 2,
        "logs": 1,
        "scores": 1,
        "score_configs": 1,
    }
    assert state(cfg) == initial
    assert v1.migrate(cfg)["traces"] == 0
    after = state(cfg)
    assert after[0] == initial[0] and after[1] > initial[1]
    assert after[2:] == (2, 0, 0, 1, 1, 1, 1, 1793491200000000123)
    with catalog(cfg, "green") as duck:
        assert (
            duck.execute(ml.load_sql("test_v1_read.sql")).fetchall()
            == [
                (
                    "tenant",
                    "session",
                    "trace",
                    "span",
                    1793491200000000123,
                    "OBSERVATION",
                    "[1,true]",
                    '[{"attributes":{"body":"payload"},"name":"http.request"}]',
                    "payload",
                    "test-env",
                    None,
                    None,
                )
            ]
            * 2
        )
    assert not any(v1.migrate(cfg).values())
    assert not any(v1.migrate(replace(cfg, dry_run=True), verify=True).values())
    assert state(cfg) == after
    with catalog(cfg, "blue") as duck:
        duck.execute(ml.load_sql("test_v1_late.sql"))
    assert v1.migrate(replace(cfg, dry_run=True))["traces"] == 1
    assert not any(v1.migrate(cfg).values())
    assert state(cfg)[-1] == 1793491200000000456
    with catalog(cfg, "green") as duck:
        assert len(duck.execute(ml.load_sql("test_v1_read.sql")).fetchall()) == 3
        duck.execute(ml.load_sql("test_v1_extra.sql"))
    before = state(cfg)
    with pytest.raises(ValueError, match="destination"):
        v1.migrate(cfg)
    assert state(cfg) == before
    with catalog(cfg, "blue") as duck:
        duck.execute(ml.load_sql("test_v1_recording.sql"))
    with pytest.raises(ValueError, match="independent trusted provenance"):
        v1.migrate(replace(cfg, dry_run=True))


def test_reject_ambiguous_catalogs(local_db):
    for cfg in (
        replace(local_db, src_schema="green"),
        replace(local_db, src_data_path=local_db.dst_data_path),
        replace(local_db, dst_data_path=local_db.src_data_path + "subfolder/"),
        replace(local_db, src_auto_migrate=True),
        replace(local_db, dst_schema="absent"),
    ):
        with pytest.raises(ValueError):
            v1.migrate(cfg)


@pytest.mark.parametrize(
    ("fixture", "side", "message"),
    [
        ("test_v1_log_drift.sql", "green", "unexpected destination rows"),
        ("test_v1_bad_time.sql", "blue", "bounded rows differ"),
        ("test_v1_unknown_tenant.sql", "blue", "source workspace binding"),
        ("test_v1_unknown_binding.sql", "pg", "unsafe bindings"),
        ("test_v1_stale_cache.sql", "pg", "stale derived data"),
    ],
)
def test_reject_drift_without_mutation(local_db, fixture, side, message):
    if side == "pg":
        with psycopg.connect(local_db.pg_dsn) as pg:
            pg.execute(ml.load_sql(fixture))
    else:
        with catalog(local_db, side) as duck:
            duck.execute(ml.load_sql(fixture))
    before = state(local_db)
    with pytest.raises(ValueError, match=message):
        v1.migrate(replace(local_db, dry_run=True))
    assert state(local_db) == before


def test_reject_ambiguous_promotions():
    with pytest.raises(ValueError, match="duplicate"):
        v1.promotion_columns("""target: {kind: telemetry_columns, tables: [traces]}
columns: [{name: same}, {name: Same}]
""")


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q", *sys.argv[1:]]))
