"""SQLAlchemy Core tables shared by both serving engines. All keys are tenant scoped."""

import sqlalchemy as sa
from pgvector.sqlalchemy import Vector
from sqlalchemy import (
    JSON,
    Index,
    Table,
    Text,
)
from sqlalchemy import BigInteger as Int
from sqlalchemy import Column as C
from sqlalchemy import UniqueConstraint as Unique

meta = sa.MetaData()


def key(name="workspace"):
    return C(name, Text, primary_key=True)


def txt(name):
    return C(name, Text, nullable=False)


def num(name):
    return C(name, Int, nullable=False)


streams = Table("am_stream", meta, key(), num("cursor"))
events = Table(
    "am_event",
    meta,
    key(),
    key("event_id"),
    num("position"),
    txt("actor"),
    txt("task"),
    txt("session"),
    txt("kind"),
    txt("ref"),
    txt("digest"),
    C("hidden", sa.Boolean, nullable=False, default=False),
    C("payload", JSON, nullable=False),
    Unique("workspace", "position"),
)
Index(
    "am_history",
    events.c.workspace,
    events.c.actor,
    events.c.session,
    events.c.position,
)
Index(
    "am_receipts",
    events.c.workspace,
    events.c.actor,
    events.c.session,
    events.c.ref,
    events.c.kind,
)

Index(
    "am_sources", events.c.workspace, events.c.actor, events.c.task, events.c.position
)
specs = Table(
    "am_ontology",
    meta,
    key(),
    key("name"),
    key("version"),
    txt("digest"),
    C("definition", JSON, nullable=False),
)
builds = Table(
    "am_build",
    meta,
    key(),
    key("build"),
    txt("profile"),
    txt("pipeline"),
    txt("ontology"),
    txt("version"),
    num("cursor"),
    C("active", sa.Boolean, nullable=False),
    sa.ForeignKeyConstraint(
        ["workspace", "ontology", "version"],
        ["am_ontology.workspace", "am_ontology.name", "am_ontology.version"],
    ),
)
Index(
    "am_active",
    builds.c.workspace,
    builds.c.profile,
    unique=True,
    sqlite_where=builds.c.active,
    postgresql_where=builds.c.active,
)
nodes = Table(
    "am_entity",
    meta,
    key(),
    key("build"),
    key("id"),
    txt("kind"),
    txt("natural_key"),
    Unique("workspace", "build", "kind", "natural_key"),
)
claims = Table(
    "am_claim_revision",
    meta,
    key(),
    key("build"),
    key("id"),
    txt("slot"),
    txt("actor"),
    txt("subject"),
    txt("predicate"),
    txt("task"),
    C("target", Text),
    C("value", JSON(none_as_null=True)),
    txt("content"),
    num("revision"),
    num("valid_from"),
    num("known_from"),
    C("known_to", Int),
    C("hidden", sa.Boolean, nullable=False, default=False),
    C("inputs", JSON, nullable=False),
    C("withdrawn", sa.Boolean, nullable=False),
    Unique("workspace", "build", "slot", "revision"),
    sa.ForeignKeyConstraint(
        ["workspace", "build", "subject"],
        ["am_entity.workspace", "am_entity.build", "am_entity.id"],
    ),
    sa.ForeignKeyConstraint(
        ["workspace", "build", "target"],
        ["am_entity.workspace", "am_entity.build", "am_entity.id"],
    ),
)
c = claims.c
head = c.known_to.is_(None)
live = head & ~c.withdrawn & ~c.hidden
Index(
    "am_head",
    c.workspace,
    c.build,
    c.slot,
    unique=True,
    sqlite_where=head,
    postgresql_where=head,
)
Index(
    "am_forward",
    c.workspace,
    c.build,
    c.actor,
    c.predicate,
    c.task,
    sqlite_where=live,
    postgresql_where=live,
)
Index(
    "am_reverse",
    c.workspace,
    c.build,
    c.target,
    c.predicate,
    c.actor,
    sqlite_where=live,
    postgresql_where=live,
)
Index("am_time", c.workspace, c.build, c.actor, c.task, c.known_from)
support = Table(
    "am_support",
    meta,
    key(),
    key("build"),
    key("id"),
    key("event_id"),
    sa.ForeignKeyConstraint(
        ["workspace", "build", "id"],
        [
            "am_claim_revision.workspace",
            "am_claim_revision.build",
            "am_claim_revision.id",
        ],
    ),
    sa.ForeignKeyConstraint(
        ["workspace", "event_id"], ["am_event.workspace", "am_event.event_id"]
    ),
)
Index("am_impact", support.c.workspace, support.c.event_id, support.c.build)
spaces = Table("am_space", meta, key(), key("build"), key("space"), num("dim"))
vectors = Table(
    "am_embedding",
    meta,
    key(),
    key("build"),
    key("space"),
    key("id"),
    C("vector", sa.LargeBinary().with_variant(Vector(), "postgresql"), nullable=False),
    sa.ForeignKeyConstraint(
        ["workspace", "build", "id"],
        [
            "am_claim_revision.workspace",
            "am_claim_revision.build",
            "am_claim_revision.id",
        ],
    ),
    sa.ForeignKeyConstraint(
        ["workspace", "build", "space"],
        ["am_space.workspace", "am_space.build", "am_space.space"],
    ),
)

# A graph belongs to exactly one immutable claim revision. Its source remains
# subject to journal suppression even when a historical cutoff is requested.
graphs = Table(
    "am_graph",
    meta,
    key(),
    key("build"),
    key("id"),
    txt("iri"),
    C("exclusive", sa.Boolean, nullable=False),
    C("excluded", sa.Boolean, nullable=False),
    C("types", JSON, nullable=False),
    C("inferred", JSON, nullable=False),
    sa.ForeignKeyConstraint(
        ["workspace", "build", "id"],
        [
            "am_claim_revision.workspace",
            "am_claim_revision.build",
            "am_claim_revision.id",
        ],
    ),
)
terms = Table("am_term", meta, key(), key("term"), txt("encoding"))
quads = Table(
    "am_quad",
    meta,
    key(),
    key("build"),
    key("id"),
    key("s"),
    key("p"),
    key("o"),
    C("inferred", sa.Boolean, nullable=False),
    sa.ForeignKeyConstraint(
        ["workspace", "build", "id"],
        ["am_graph.workspace", "am_graph.build", "am_graph.id"],
    ),
    *(
        sa.ForeignKeyConstraint(
            ["workspace", role], ["am_term.workspace", "am_term.term"]
        )
        for role in ("s", "p", "o")
    ),
)
Index(
    "am_quad_predicate",
    quads.c.workspace,
    quads.c.build,
    quads.c.p,
    quads.c.o,
    quads.c.id,
)
Index(
    "am_quad_subject",
    quads.c.workspace,
    quads.c.build,
    quads.c.s,
    quads.c.p,
    quads.c.id,
)
rejected = Table(
    "am_validation_failure",
    meta,
    key(),
    key("build"),
    key("event_id"),
    num("position"),
    txt("reason"),
    sa.ForeignKeyConstraint(
        ["workspace", "build"], ["am_build.workspace", "am_build.build"]
    ),
    sa.ForeignKeyConstraint(
        ["workspace", "event_id"], ["am_event.workspace", "am_event.event_id"]
    ),
)

grants = Table("am_read_grant", meta, key(), key("actor"), key("principal"), key("via"))
generations = Table(
    "am_search_generation",
    meta,
    key(),
    key("build"),
    key("space"),
    num("cursor"),
    txt("checksum"),
    C("artifact", sa.LargeBinary, nullable=False),
    C("labels", JSON, nullable=False),
    sa.ForeignKeyConstraint(
        ["workspace", "build"], ["am_build.workspace", "am_build.build"]
    ),
)
