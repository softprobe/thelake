"""Read evidence and scoped claims on consistent snapshots."""

import json
import re

import sqlalchemy as sa
from sqlalchemy import select

from .ontology import Invalid, NotReady, digest
from .projection import applicable, render_graph
from .rdf import S, rdf_profile
from .schema import builds, claims, events, live, support


def check(limit, cutoff, current, minimum):
    if not 1 <= limit <= 200 or cutoff < 0:
        raise Invalid("invalid limit or snapshot")
    if cutoff > current or (minimum is not None and minimum > cutoff):
        raise NotReady("requested commit is not available yet")


def item(row, state):
    return {
        "id": row.id,
        "claim_id": row.slot,
        "type": f"{state.ontology}.{row.predicate}",
        "predicate": row.predicate,
        "value": row.value,
        "content": row.content,
        "subject": row.subject,
        "target": row.target,
        "task_id": row.task,
        "valid_from": row.valid_from,
        "known_from": row.known_from,
        "revision": row.revision,
        "withdrawn": row.withdrawn,
        "evidence": [row.event_id],
    }


def graph_item(group, state):
    row = group[-1]
    result = item(row, state)
    result.update(
        evidence=[r.event_id for r in group],
        graph_iri=row.iri,
        revisions=[r.id for r in group],
        types=row.types,
        inferred_types=row.inferred,
        type=str(
            S.WantAction
            if row.predicate == str(S.departureAirport)
            else S.Claim
            if row.predicate == str(S.about)
            else S.Message
        ),
    )
    return result


def budget(rows, max_tokens, limit):
    page = []
    for r in rows:
        if max_tokens is not None:
            size = len(r["content"].encode())
            if size > max_tokens:
                continue
            max_tokens -= size
        page.append(r)
        if len(page) == limit:
            break
    return page


class Reads:
    def _snapshot(self):
        db = self.engine.connect()
        if db.dialect.name == "postgresql":
            db.execution_options(isolation_level="REPEATABLE READ")
        return db

    def _messages(self, user_id, cutoff):
        e = events.c
        r = events.alias("receipt").c
        delivered = sa.exists().where(
            r.workspace == e.workspace,
            r.actor == e.actor,
            r.session == e.session,
            r.task == e.task,
            r.ref == e.event_id,
            r.kind == "message.delivered",
            r.position <= cutoff,
            ~r.hidden,
        )
        return select(events).where(
            e.workspace == self.workspace,
            e.actor == user_id,
            e.position <= cutoff,
            ~e.hidden,
            (e.kind == "message.accepted")
            | ((e.kind == "message.generated") & delivered),
        )

    def history(
        self, session_id, user_id, limit=20, before=None, snapshot=None, min_commit=None
    ):
        with self._snapshot() as db:
            current = self._cursor(db)
            cutoff = current if snapshot is None else snapshot
            check(limit, cutoff, current, min_commit)
            e = events.c
            query = self._messages(user_id, cutoff).where(e.session == session_id)
            if before is not None:
                query = query.where(e.position < before)
            rows = (
                db.execute(query.order_by(e.position.desc()).limit(limit + 1))
                .mappings()
                .all()
            )
            page = [
                {
                    "id": row.event_id,
                    "role": "user" if row.kind == "message.accepted" else "assistant",
                    "content": row.payload["content"],
                    "position": row.position,
                    "task_id": row.task,
                }
                for row in reversed(rows[:limit])
            ]
            return {
                "items": page,
                "before": page[0]["position"] if len(rows) > limit else None,
                "commit": cutoff,
                "completeness": "unknown",
            }

    def get(self, record_id, user_id, include=None):
        include = set(include or [])
        if include - {"evidence", "derivation", "graph"}:
            raise Invalid("unknown expansion")
        w = self.workspace
        with self._snapshot() as db:
            e, c = events.c, claims.c
            if not record_id.startswith("rev:"):
                row = (
                    db.execute(
                        select(events).where(
                            e.workspace == w,
                            e.actor == user_id,
                            e.event_id == record_id,
                            ~e.hidden,
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    raise KeyError(record_id)
                data = dict(row.payload, id=row.event_id, commit=row.position)
                if "derivation" in include:
                    data["derived"] = db.scalars(
                        select(c.id)
                        .join(support)
                        .where(
                            c.workspace == w,
                            c.actor == user_id,
                            support.c.event_id == record_id,
                            ~c.hidden,
                        )
                        .limit(100)
                    ).all()
                return data
            row = (
                db.execute(
                    select(claims, support.c.event_id)
                    .join(support)
                    .where(
                        c.workspace == w,
                        c.actor == user_id,
                        c.id == record_id,
                        ~c.hidden,
                    )
                )
                .mappings()
                .one_or_none()
            )
            if row is None:
                raise KeyError(record_id)
            state = self._build(db, row.build)
            data = item(row, state)
            if rdf_profile(state.definition):
                data["type"] = (
                    str(S.Message) if row.withdrawn else state.definition["root"]
                )
            if "graph" in include and rdf_profile(state.definition):
                data.update(render_graph(db, w, row))
            if "evidence" in include:
                data["sources"] = db.scalars(
                    select(e.payload).where(
                        e.workspace == w, e.actor == user_id, e.event_id == row.event_id
                    )
                ).all()
            if "derivation" in include:
                data["derivation"] = {
                    "build": row.build,
                    "profile": state.profile,
                    "pipeline": state.pipeline,
                    "inputs": row.inputs,
                    "ontology": state.ontology,
                    "version": state.version,
                    "commit": row.known_from,
                }
            return data

    def incoming(self, user_id, kind, key, *, task_id="", profile="default", limit=20):
        """Current incoming edges for one actor and exact task scope."""
        if not 1 <= limit <= 200:
            raise Invalid("invalid limit")
        c, b = claims.c, builds.c
        with self._snapshot() as db:
            state = (
                db.execute(
                    select(builds).where(
                        b.workspace == self.workspace, b.profile == profile, b.active
                    )
                )
                .mappings()
                .one_or_none()
            )
            if not state:
                raise KeyError(profile)
            if rdf_profile(self._build(db, state.build).definition):
                groups, _ = applicable(
                    db, self.workspace, state.build, user_id, task_id, state.cursor
                )
                return [
                    graph_item(group, state)
                    for group in groups
                    if group[-1].target == digest([self.workspace, kind, key])
                    and group[-1].task == task_id
                ][:limit]
            query = (
                select(claims, support.c.event_id)
                .join(support)
                .where(
                    c.workspace == self.workspace,
                    c.build == state.build,
                    c.target == digest([kind, key]),
                    c.actor == user_id,
                    c.task == task_id,
                    live,
                )
            )
            return [
                item(r, state)
                for r in db.execute(query.order_by(c.predicate).limit(limit)).mappings()
            ]

    def _sources(
        self,
        db,
        user_id,
        query,
        task_id,
        limit,
        known_at,
        as_of,
        min_commit,
        max_tokens,
        types,
    ):
        current = self._cursor(db)
        cutoff = current if known_at is None else known_at
        check(limit, cutoff, current, min_commit)
        e = events.c
        stmt = self._messages(user_id, cutoff).where(e.task.in_(["", task_id]))
        if types is not None:
            stmt = stmt.where(e.kind.in_(types))
        if as_of is not None:
            stmt = stmt.where(
                sa.cast(e.payload["timestamp_ns"].as_string(), sa.BigInteger) <= as_of
            )
        if query.strip():
            stmt = stmt.where(
                e.payload["content"]
                .as_string()
                .icontains(query.strip(), autoescape=True)
            )
        rows = (
            db.execute(stmt.order_by(e.position.desc()).limit(limit + 1))
            .mappings()
            .all()
        )
        hits = [
            {
                "id": r.event_id,
                "type": r.kind,
                "evidence": [r.event_id],
                "content": r.payload["content"],
                "task_id": r.task,
            }
            for r in rows
        ]
        page = budget(hits, max_tokens, limit)
        return {
            "items": page,
            "profile": "simple",
            "truncated": len(page) < len(rows),
            "commit": current,
            "known_at": cutoff,
            "indexed_through": current,
            "index_status": "current",
        }

    def recall(
        self,
        user_id,
        query="",
        task_id="",
        profile="default",
        limit=20,
        known_at=None,
        as_of=None,
        min_commit=None,
        max_tokens=None,
        types=None,
        vector=None,
        space=None,
        plan=None,
        planned_build=None,
    ):
        if (vector is None) != (space is None):
            raise Invalid("provide vector and space together")
        with self._snapshot() as db:
            if profile == "simple":
                if vector is not None:
                    raise Invalid("simple is a text profile")
                return self._sources(
                    db,
                    user_id,
                    query,
                    task_id,
                    limit,
                    known_at,
                    as_of,
                    min_commit,
                    max_tokens,
                    types,
                )
            b, c = builds.c, claims.c
            state = (
                db.execute(
                    select(builds).where(
                        b.workspace == self.workspace, b.profile == profile, b.active
                    )
                )
                .mappings()
                .first()
            )
            if not state:
                raise KeyError(profile)
            current = self._cursor(db)
            cutoff = state.cursor if known_at is None else known_at
            check(limit, cutoff, state.cursor, min_commit)
            definition = self._build(db, state.build).definition
            rdf = rdf_profile(definition)
            extra = {}
            if rdf:
                groups, withdrawal = applicable(
                    db, self.workspace, state.build, user_id, task_id, cutoff, as_of
                )
                rows = [graph_item(g, state) for g in groups]
                if types is not None:
                    rows = [
                        r
                        for r in rows
                        if set(types).intersection(
                            [r["predicate"], *r["types"], *r["inferred_types"]]
                        )
                    ]
                rows.sort(key=lambda r: r["known_from"], reverse=True)
                extra = {"withdrawal": withdrawal}
            else:
                stmt = (
                    select(claims, support.c.event_id)
                    .join(support)
                    .where(
                        c.workspace == self.workspace,
                        c.build == state.build,
                        c.actor == user_id,
                        c.task.in_(["", task_id]),
                    )
                )
                if types is not None:
                    stmt = stmt.where(
                        c.predicate.in_(
                            [name.removeprefix(state.ontology + ".") for name in types]
                        )
                    )
                if as_of is not None:
                    stmt = stmt.where(c.valid_from <= as_of, c.known_from <= cutoff)
                elif cutoff == state.cursor:
                    stmt = stmt.where(live)
                else:
                    stmt = stmt.where(
                        c.known_from <= cutoff,
                        (c.known_to.is_(None)) | (c.known_to > cutoff),
                    )
                # Resolve the revision, including withdrawals, before task precedence and ranking.
                latest = {}
                for row in db.execute(
                    stmt.order_by(c.known_from.desc(), c.id)
                ).mappings():
                    latest.setdefault(row.slot, row)
                winners = {}
                for row in latest.values():
                    if (
                        not row.withdrawn
                        and not row.hidden
                        and (row.task or row.predicate not in winners)
                    ):
                        winners[row.predicate] = item(row, state)
                rows = list(winners.values())
            if planned_build is not None and planned_build != state.build:
                raise NotReady("active profile changed while planning")
            if plan is not None:
                from .resolve import calculation

                if not rdf or definition["root"] != str(S.Claim):
                    raise Invalid("event plan requires claim profile")
                computed = calculation(rows, plan, as_of, definition)
                if not computed and plan.focus != "both":
                    rows = [
                        r
                        for r in rows
                        if json.loads(r["value"])["generated"]
                        == (plan.focus == "assistant")
                    ]
                if computed:
                    extra["calculation"] = computed
                    ids = set(computed["revisions"])
                    rows = [r for r in rows if r["id"] in ids]
            pending = 0
            exact = rdf and definition["root"] == str(S.WantAction)
            if "calculation" in extra:
                query, vector = "", None
                if max_tokens is not None:
                    size = len(extra["calculation"]["text"].encode())
                    if size > max_tokens:
                        del extra["calculation"]
                        max_tokens = 0
                    else:
                        max_tokens -= size
            if exact and withdrawal:
                extra["answer"] = (
                    "The departure preference was explicitly withdrawn. No preferred departure airport applies."
                )
            elif vector is not None:
                dist = self._distances(
                    db, state.build, [r["id"] for r in rows], space, vector
                )
                pending = len(rows) - len(dist)
                rows = [dict(r, distance=dist.get(r["id"])) for r in rows]
                rows.sort(key=lambda r: (r["distance"] is None, r["distance"]))
                if rdf and query.strip():
                    terms = {
                        term
                        for term in re.findall(r"\w+", query.casefold())
                        if len(term) > 2
                    }
                    for rank, row in enumerate(rows, 1):
                        row["score"] = 1 / (60 + rank)
                        row["matches"] = len(
                            terms.intersection(
                                re.findall(r"\w+", row["content"].casefold())
                            )
                        )
                    for rank, row in enumerate(
                        sorted(rows, key=lambda r: -r["matches"]), 1
                    ):
                        if row["matches"]:
                            row["score"] += 1 / (60 + rank)
                    rows.sort(key=lambda row: -row["score"])
            elif query.strip() and not exact:
                terms = set(re.findall(r"\w+", query.casefold()))
                for r in rows:
                    r["score"] = len(
                        terms.intersection(
                            re.findall(
                                r"\w+", r["content"].casefold().replace("_", " ")
                            )
                        )
                    )
                rows = sorted(
                    (r for r in rows if r["score"]), key=lambda r: -r["score"]
                )
            page = budget(rows, max_tokens, limit)
            if exact and page and len(page) == len(rows):
                extra["answer"] = " ".join(sorted(r["value"] for r in page))
            return {
                **extra,
                "items": page,
                "profile": profile,
                "truncated": len(page) < len(rows),
                "commit": current,
                "known_at": cutoff,
                "build": state.build,
                "indexed_through": state.cursor,
                "index_status": "current"
                if state.cursor == current and not pending
                else "stale",
                "missing_vectors": pending,
            }
