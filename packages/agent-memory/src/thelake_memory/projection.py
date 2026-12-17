"""Transactional publication and time-scoped resolution of RDF evidence."""

import json
from collections import defaultdict
from datetime import UTC, datetime
from itertools import groupby

import sqlalchemy as sa
from rdflib import Dataset, Literal, URIRef
from rdflib.namespace import RDF, XSD

from .ontology import Invalid, digest
from .rdf import PROV, TIME, S, iri, materialize, rdf_profile, validate_batch
from .schema import claims, graphs, nodes, quads, rejected, support, terms


def encode_term(node):
    term = (
        [str(node)]
        if isinstance(node, URIRef)
        else [str(node), str(node.datatype) if node.datatype else None, node.language]
    )
    return json.dumps(term, ensure_ascii=False)


def decode_term(encoded):
    value, *metadata = json.loads(encoded)
    if not metadata:
        return URIRef(value)
    datatype, language = metadata
    return Literal(
        value,
        datatype=URIRef(datatype) if datatype else None,
        lang=language,
        normalize=False,
    )


def publish_graphs(store, db, job, proposals):
    w, b, ev = store.workspace, job.build, job.event
    actor, task = ev["user_id"], ev["task_id"]
    travel = job.ontology["root"] == str(S.WantAction)
    claims_profile = job.ontology["root"] == str(S.Claim)
    pred = str(S.departureAirport if travel else S.about if claims_profile else S.text)
    common = {"workspace": w, "build": b}
    try:
        records = validate_batch(job, proposals)
        prepared = []
        for record in records:
            slot = digest([w, b, actor, task, ev["event_id"], record.value])
            if claims_profile:
                slot = digest([slot, record.description])
            rid = "rev:" + digest([b, slot])
            graph, inferred = materialize(record, job, rid)
            prepared.append((record, slot, rid, graph, inferred))
    except Invalid as exc:
        db.execute(
            rejected.insert().values(
                **common, event_id=ev["event_id"], position=job.cursor, reason=str(exc)
            )
        )
        return
    if not prepared:
        return

    def entity(kind, key):
        identity = digest([w, kind, key])
        store._ensure(db, nodes, build=b, id=identity, kind=kind, natural_key=key)
        return identity

    subject = entity("Person", actor)
    names = {}

    def term(value):
        key = encode_term(value)
        if key not in names:
            names[key] = digest(key)
            store._ensure(db, terms, term=names[key], encoding=key)
        return names[key]

    for record, slot, rid, graph, inferred in prepared:
        target = entity("Airport", record.value) if travel and record.value else None
        db.execute(
            claims.insert().values(
                **common,
                id=rid,
                slot=slot,
                actor=actor,
                subject=subject,
                task=task,
                target=target,
                predicate=pred,
                value=record.value,
                content=record.description,
                inputs=[],
                revision=1,
                valid_from=ev["timestamp_ns"],
                known_from=job.cursor,
                withdrawn=record.value is None or record.excluded,
            )
        )
        db.execute(support.insert().values(**common, id=rid, event_id=ev["event_id"]))
        db.execute(
            graphs.insert().values(
                **common,
                id=rid,
                iri=str(iri(w, "graph", rid)),
                exclusive=record.exclusive,
                excluded=record.excluded,
                types=sorted({str(o) for o in graph.objects(None, RDF.type)}),
                inferred=sorted({str(o) for _, p, o in inferred if p == RDF.type}),
            )
        )
        rows = [
            dict(**common, id=rid, s=term(s), p=term(p), o=term(o), inferred=derived)
            for triples, derived in [(graph, False), (inferred, True)]
            for s, p, o in triples
        ]
        if rows:
            db.execute(quads.insert(), rows)


def applicable(db, workspace, build, actor, task, cutoff, as_of=None):
    """Fold non-suppressed evidence, preserving alternatives and confirmations."""
    c, g = claims.c, graphs.c
    query = (
        sa.select(
            claims,
            support.c.event_id,
            g.iri,
            g.exclusive,
            g.excluded,
            g.types,
            g.inferred,
        )
        .join_from(claims, graphs)
        .join_from(claims, support)
        .where(
            c.workspace == workspace,
            c.build == build,
            c.actor == actor,
            c.task.in_(["", task]),
            c.known_from <= cutoff,
            ~c.hidden,
        )
    )
    if as_of is not None:
        query = query.where(c.valid_from <= as_of)
    rows = db.execute(query.order_by(c.known_from, c.id)).mappings()
    scopes = defaultdict(dict)
    withdrawals = {}
    excluded = defaultdict(set)
    messages = False
    for _, batch in groupby(rows, key=lambda r: r.known_from):
        for i, row in enumerate(batch):
            active = scopes[row.task]
            messages = row.predicate in (str(S.text), str(S.about))
            if i == 0 and row.exclusive:
                active.clear()
                excluded[row.task].clear()
            if row.excluded:
                active.pop(row.value, None)
                excluded[row.task].add(row.value)
            elif row.withdrawn:
                withdrawals[row.task] = [row.event_id]
            else:
                active.setdefault(row.id if messages else row.value, []).append(row)
                excluded[row.task].discard(row.value)
                withdrawals.pop(row.task, None)
    defaults = {
        key: group for key, group in scopes[""].items() if key not in excluded[task]
    }
    active = (defaults | scopes[task]) if messages else (scopes[task] or defaults)
    return list(active.values()), [] if active else withdrawals.get(
        task, withdrawals.get("", [])
    )


def render_graph(db, workspace, row):
    """Reconstitute only one authorized signed-off assertion and its provenance."""
    ds = Dataset()
    graph_id = iri(workspace, "graph", row.id)
    g = ds.graph(graph_id)
    inferred = ds.graph(iri(workspace, "entailment", row.id))
    q = quads.c
    t = [terms.alias(name) for name in ("subject", "predicate", "object")]
    query = sa.select(*(alias.c.encoding for alias in t), q.inferred).select_from(quads)
    for alias, column in zip(t, (q.s, q.p, q.o), strict=True):
        query = query.join(
            alias, (alias.c.workspace == q.workspace) & (alias.c.term == column)
        )
    query = query.where(q.workspace == workspace, q.build == row.build, q.id == row.id)
    for s, p, o, derived in db.execute(query):
        (inferred if derived else g).add(
            (decode_term(s), decode_term(p), decode_term(o))
        )
    meta = ds.default_graph
    src = iri(workspace, "event", row.event_id)
    run = iri(workspace, "run", row.build, row.event_id)
    meta.add((graph_id, RDF.type, PROV.Entity))
    meta.add((graph_id, PROV.wasDerivedFrom, src))
    meta.add((graph_id, PROV.wasGeneratedBy, run))
    meta.add((src, RDF.type, PROV.Entity))
    meta.add((run, RDF.type, PROV.Activity))
    meta.add((run, PROV.used, src))
    instant = iri(workspace, "time", row.valid_from)
    meta.add((src, TIME.hasTime, instant))
    meta.add((instant, RDF.type, TIME.Instant))

    stamp = datetime.fromtimestamp(row.valid_from // 10**9, UTC).strftime(
        "%Y-%m-%dT%H:%M:%S"
    )
    meta.add(
        (
            instant,
            TIME.inXSDDateTimeStamp,
            Literal(
                f"{stamp}.{row.valid_from % 10**9:09}Z", datatype=XSD.dateTimeStamp
            ),
        )
    )
    if inferred:
        meta.add((inferred.identifier, PROV.wasDerivedFrom, graph_id))
        meta.add(
            (
                inferred.identifier,
                PROV.wasDerivedFrom,
                iri(workspace, "profile", row.build),
            )
        )
    return {"graph_iri": str(graph_id), "graph": ds.serialize(format="trig")}


class Projection:
    def rejections(self, build):
        r = rejected.c
        with self._snapshot() as db:
            return [
                dict(row)
                for row in db.execute(
                    sa.select(rejected)
                    .where(r.workspace == self.workspace, r.build == build)
                    .order_by(r.position)
                ).mappings()
            ]

    def _existing(self, db, build, event, cutoff):
        state = self._build(db, build)
        if not rdf_profile(state.definition):
            c = claims.c
            from .schema import live

            return db.execute(
                sa.select(claims)
                .where(
                    c.workspace == self.workspace,
                    c.build == build,
                    c.actor == event["user_id"],
                    c.task == event["task_id"],
                    live,
                )
                .order_by(c.predicate)
            ).mappings()
        if state.definition["root"] in (str(S.Message), str(S.Claim)):
            return []
        groups, _ = applicable(
            db, self.workspace, build, event["user_id"], event["task_id"], cutoff
        )
        return [r for group in groups for r in group if r.task == event["task_id"]]

    def match(
        self,
        user_id,
        *,
        predicate,
        literal=None,
        task_id="",
        known_at=None,
        as_of=None,
        profile="default",
        limit=20,
    ):
        """Match asserted or entailed predicate edges after resolving task scope."""
        from .reads import check
        from .schema import builds

        b, q = builds.c, quads.c
        with self._snapshot() as db:
            build = db.scalar(
                sa.select(b.build).where(
                    b.workspace == self.workspace, b.profile == profile, b.active
                )
            )
            if not build:
                raise KeyError(profile)
            state = self._build(db, build)
            if not rdf_profile(state.definition):
                raise Invalid("RDF profile required")
            cutoff = state.cursor if known_at is None else known_at
            check(limit, cutoff, state.cursor, None)
            groups, _ = applicable(
                db, self.workspace, build, user_id, task_id, cutoff, as_of
            )
            if not groups:
                return []
            query = sa.select(q.id).where(
                q.workspace == self.workspace,
                q.build == build,
                q.p == digest(encode_term(URIRef(predicate))),
            )
            if literal is not None:
                query = query.where(q.o == digest(encode_term(Literal(literal))))
            ids = [group[-1].id for group in groups]
            matched = []
            for offset in range(0, len(ids), 500):
                subset = ids[offset : offset + 500]
                found = set(db.scalars(query.where(q.id.in_(subset))))
                matched.extend(rid for rid in subset if rid in found)
                if len(matched) >= limit:
                    break
            return matched[:limit]
