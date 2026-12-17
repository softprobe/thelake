"""One transactional event stream per workspace. Model calls run outside transactions."""

import threading
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from sqlalchemy import insert, select, update

from .access import Access
from .ontology import (
    Conflict,
    Invalid,
    NotReady,
    digest,
    validate_changes,
    validate_profile,
)
from .projection import Projection, publish_graphs
from .rdf import rdf_profile, speaker
from .reads import Reads
from .schema import (
    builds,
    claims,
    events,
    head,
    meta,
    nodes,
    specs,
    streams,
    support,
    vectors,
)
from .vector import Embeddings


@dataclass(frozen=True)
class Job:
    workspace: str
    build: str
    cursor: int
    event: dict
    existing: list[dict]
    ontology: dict
    skip: bool


class Store(Reads, Embeddings, Projection, Access):
    def __init__(self, url: str, workspace: str):
        if not workspace.strip():
            raise Invalid("missing workspace")
        self.workspace = workspace
        self._indexes = {}
        self._index_lock = threading.RLock()
        self.engine = sa.create_engine(url)
        engine = self.engine.dialect.name
        if engine not in ("sqlite", "postgresql"):
            raise Invalid("SQLite or PostgreSQL required")
        if engine == "sqlite":

            def sql(name):
                return Path(__file__).with_name(f"{name}.sql").read_text()

            foreign_keys, read, bootstrap = map(
                sql, ["foreign_keys", "read", "bootstrap"]
            )

            @sa.event.listens_for(self.engine, "connect")
            def fk(conn, _):
                conn.isolation_level = None
                conn.execute(foreign_keys)

            @sa.event.listens_for(self.engine, "begin")
            def begin(db):
                db.exec_driver_sql(
                    bootstrap if db.get_execution_options().get("bootstrap") else read
                )

        with self.engine.execution_options(bootstrap=True).begin() as db:
            self._schema_lock(db)
            meta.create_all(
                db, tables=[t for t in meta.sorted_tables if t is not vectors]
            )
            self._ensure(db, streams, cursor=0)

    @staticmethod
    def _schema_lock(db):
        if db.dialect.name == "postgresql":
            db.execute(
                select(
                    sa.func.pg_advisory_xact_lock(sa.func.hashtext("thelake.am.schema"))
                )
            )

    def close(self):
        self._indexes.clear()
        self.engine.dispose()

    def _ensure(self, db, table, **kw):
        from sqlalchemy.dialects import postgresql, sqlite

        dialect = sqlite if self.engine.dialect.name == "sqlite" else postgresql
        db.execute(
            dialect.insert(table)
            .values(workspace=self.workspace, **kw)
            .on_conflict_do_nothing()
        )

    def _cursor(self, db, *, lock=False):
        stmt = (
            update(streams).values(cursor=streams.c.cursor).returning(streams.c.cursor)
            if lock
            else select(streams.c.cursor)
        )
        return db.execute(
            stmt.where(streams.c.workspace == self.workspace)
        ).scalar_one()

    def append(self, batch):
        """Return the committed high water mark. Retries may have new span IDs and timestamps."""
        w = self.workspace
        with self.engine.begin() as db:
            cursor = self._cursor(db, lock=True)
            for entry in batch:
                data = {
                    k: v
                    for k, v in entry.items()
                    if k not in {"trace_id", "span_id", "timestamp_ns"}
                }
                eid = entry["event_id"]
                if (
                    not eid
                    or eid.startswith("rev:")
                    or not entry["user_id"]
                    or not entry["event_type"]
                ):
                    raise Invalid("missing identity or reserved event prefix")
                fingerprint = digest(data)
                old = db.scalar(
                    select(events.c.digest).where(
                        events.c.workspace == w, events.c.event_id == eid
                    )
                )
                if old:
                    if old != fingerprint:
                        raise Conflict(f"event {eid} already has different content")
                    continue
                if entry["event_type"] == "source.retracted":
                    self._suppress(db, entry)
                cursor += 1
                db.execute(
                    insert(events).values(
                        workspace=w,
                        event_id=eid,
                        position=cursor,
                        actor=entry["user_id"],
                        task=entry["task_id"],
                        session=entry["session_id"],
                        kind=entry["event_type"],
                        ref=entry["ref"],
                        digest=fingerprint,
                        payload=entry,
                    )
                )
            db.execute(
                update(streams).where(streams.c.workspace == w).values(cursor=cursor)
            )
            return cursor

    def _suppress(self, db, entry):
        # This changes visibility in the append transaction, before any worker runs.
        e, c, s = events.c, claims.c, support.c
        w = self.workspace
        source = db.scalar(
            update(events)
            .where(
                e.workspace == w,
                e.actor == entry["user_id"],
                e.task == entry["task_id"],
                e.event_id == entry["ref"],
                e.kind != "source.retracted",
            )
            .values(hidden=True)
            .returning(e.event_id)
        )
        if source is None:
            raise Invalid("retraction must reference an existing source in scope")
        db.execute(
            update(claims)
            .where(
                c.workspace == w,
                sa.exists().where(
                    s.workspace == w,
                    s.build == c.build,
                    s.id == c.id,
                    s.event_id == source,
                ),
            )
            .values(hidden=True)
        )

    def install(self, definition, *, profile, pipeline):
        """The first build is active. A changed pipeline replays beside the live one."""
        if profile == "simple":
            raise Invalid("reserved source profile")
        definition = validate_profile(definition)
        w = self.workspace
        name, version = definition["name"], definition["version"]
        fingerprint = digest(definition)
        build = digest([profile, pipeline, fingerprint])
        with self.engine.begin() as db:
            self._cursor(db, lock=True)
            self._ensure(
                db,
                specs,
                name=name,
                version=version,
                digest=fingerprint,
                definition=definition,
            )
            current = db.scalar(
                select(specs.c.digest).where(
                    specs.c.workspace == w,
                    specs.c.name == name,
                    specs.c.version == version,
                )
            )
            if current != fingerprint:
                raise Conflict("ontology version is immutable")
            active = db.scalar(
                select(builds.c.build).where(
                    builds.c.workspace == w,
                    builds.c.profile == profile,
                    builds.c.active,
                )
            )
            self._ensure(
                db,
                builds,
                build=build,
                ontology=name,
                version=version,
                pipeline=pipeline,
                profile=profile,
                cursor=0,
                active=not active,
            )
        return build

    def _build(self, db, build):
        row = (
            db.execute(
                select(builds, specs.c.definition)
                .join(specs)
                .where(builds.c.workspace == self.workspace, builds.c.build == build)
            )
            .mappings()
            .first()
        )
        if row is None:
            raise KeyError(build)
        return row

    def is_active(self, build):
        with self._snapshot() as db:
            return self._build(db, build).active

    def activate(self, build):
        with self.engine.begin() as db:
            position = self._cursor(db, lock=True)
            row = self._build(db, build)
            if row.cursor < position:
                raise NotReady("build is still replaying")
            stmt = update(builds).where(
                builds.c.workspace == self.workspace, builds.c.profile == row.profile
            )
            db.execute(stmt.values(active=False))
            db.execute(stmt.where(builds.c.build == build).values(active=True))

    def _load(self, db, build, position):
        e = events.c
        row = db.execute(
            select(e.payload, e.hidden).where(
                e.workspace == self.workspace, e.position == position
            )
        ).one_or_none()
        if row is None:
            return None
        event = row.payload
        skip = row.hidden or event["event_type"] == "source.retracted"
        existing = []
        if not skip:
            current = self._existing(db, build, event, position - 1)
            existing = [
                {
                    "predicate": r.predicate,
                    "value": r.value,
                    "claim_id": r.slot,
                    "id": r.id,
                    "revision": r.revision,
                    "task_id": r.task,
                }
                for r in current
            ]
        return event, existing, skip

    def next_job(self, build):
        with self._snapshot() as db:
            state = self._build(db, build)
            position = state.cursor + 1
            data = self._load(db, build, position)
            if data is None:
                return None
            event, existing, skip = data
            return Job(
                self.workspace, build, position, event, existing, state.definition, skip
            )

    def process_one(self, build, processor):
        job = self.next_job(build)
        if job is None:
            return False
        source = deepcopy(job.event)
        if rdf_profile(job.ontology):
            source["speaker_iri"] = str(speaker(self.workspace, source))
        changes = (
            []
            if job.skip
            else processor.process(*deepcopy((source, job.existing, job.ontology)))
        )
        self.publish(job, changes)
        return True

    def publish(self, job: Job, changes: list[dict[str, Any]]):
        if job.workspace != self.workspace:
            raise Conflict("wrong workspace")
        w, b, pos = self.workspace, job.build, job.cursor
        with self.engine.begin() as db:
            self._cursor(db, lock=True)
            result = db.execute(
                update(builds)
                .where(
                    builds.c.workspace == w,
                    builds.c.build == b,
                    builds.c.cursor == pos - 1,
                )
                .values(cursor=pos)
            )
            if result.rowcount != 1:
                raise Conflict("worker checkpoint moved")
            if self._load(db, b, pos) != (job.event, job.existing, job.skip) or (
                job.skip and changes
            ):
                raise Conflict("source or existing context changed")
            ev = job.event
            ontology = self._build(db, b).definition
            if rdf_profile(ontology):
                if job.ontology != ontology:
                    raise Conflict("ontology changed")
                publish_graphs(self, db, job, changes)
                return
            validate_changes(ontology, changes)
            actor, task = ev["user_id"], ev["task_id"]

            def entity(kind, key):
                identity = digest([kind, key])
                self._ensure(
                    db, nodes, build=b, id=identity, kind=kind, natural_key=key
                )
                return identity

            for change in changes:
                pred = change["predicate"]
                rel = ontology["relations"][pred]
                slot = digest([actor, pred, task])
                old = db.scalar(
                    update(claims)
                    .where(
                        claims.c.workspace == w,
                        claims.c.build == b,
                        claims.c.slot == slot,
                        head,
                    )
                    .values(known_to=pos)
                    .returning(claims.c.revision)
                )
                value = change.get("value")
                subject = entity(rel["from"], actor)
                target = (
                    entity(rel["to"], value)
                    if value is not None and rel["to"] in ontology["entities"]
                    else None
                )
                rid = "rev:" + digest([b, slot, pos])
                db.execute(
                    insert(claims).values(
                        workspace=w,
                        build=b,
                        id=rid,
                        slot=slot,
                        revision=(old or 0) + 1,
                        actor=actor,
                        subject=subject,
                        predicate=pred,
                        task=task,
                        target=target,
                        value=value,
                        content=f"{pred}: {value}" if value is not None else "",
                        inputs=[r["id"] for r in job.existing],
                        valid_from=ev["timestamp_ns"],
                        known_from=pos,
                        withdrawn=change["op"] == "withdraw",
                    )
                )
                db.execute(
                    insert(support).values(
                        workspace=w, build=b, id=rid, event_id=ev["event_id"]
                    )
                )
