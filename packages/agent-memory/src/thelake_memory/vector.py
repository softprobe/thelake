"""Revision-bound exact search. Only score IDs selected by the relational snapshot."""

import math
import struct

import sqlalchemy as sa
from pgvector.sqlalchemy import Vector

from .ontology import Invalid
from .schema import claims, live, spaces, vectors


def checked(values):
    if (
        not isinstance(values, list)
        or not 1 <= len(values) <= 16000
        or not all(type(x) in (int, float) and abs(x) < 1e18 for x in values)
        or math.hypot(*values) < 1e-18
    ):
        raise Invalid("expected a finite nonzero vector")
    return values


def packed(values):
    return struct.pack(f"<{len(values)}f", *values)


class Embeddings:
    def _dim(self, db, b, space):
        s = spaces.c
        return db.scalar(
            sa.select(s.dim).where(
                s.workspace == self.workspace, s.build == b, s.space == space
            )
        )

    def missing_vectors(self, build, space, limit=32):
        c, v = claims.c, vectors.c
        query = sa.select(c.id, c.content).where(
            c.workspace == self.workspace, c.build == build, live
        )
        with self.engine.connect() as db:
            if self._dim(db, build, space):
                query = query.where(
                    ~sa.exists().where(
                        v.workspace == c.workspace,
                        v.build == c.build,
                        v.space == space,
                        v.id == c.id,
                    )
                )
            return (
                db.execute(query.order_by(c.known_from, c.id).limit(limit))
                .mappings()
                .all()
            )

    def embed(self, build, record_id, space, vector):
        checked(vector)
        if not space:
            raise Invalid("space required")
        with self.engine.begin() as db:
            self._cursor(db, lock=True)
            c = claims.c
            if not db.scalar(
                sa.select(c.id).where(
                    c.workspace == self.workspace,
                    c.build == build,
                    c.id == record_id,
                    live,
                )
            ):
                return False
            if self._dim(db, build, space) is None:
                self._schema_lock(db)
                vectors.create(db, checkfirst=True)
                self._ensure(db, spaces, build=build, space=space, dim=len(vector))
            if self._dim(db, build, space) != len(vector):
                raise Invalid("space dimensions differ")
            data = packed(vector) if db.dialect.name == "sqlite" else vector
            self._ensure(
                db, vectors, build=build, id=record_id, space=space, vector=data
            )
            return True

    def _distances(self, db, build, ids, space, vector):
        checked(vector)
        dim = self._dim(db, build, space)
        if not dim:
            return {}
        if dim != len(vector):
            raise Invalid("space dimensions differ")
        v = vectors.c
        if db.dialect.name == "sqlite":
            if not db.info.get("vec"):
                import sqlite_vec

                conn = db.connection.driver_connection
                conn.enable_load_extension(True)
                try:
                    sqlite_vec.load(conn)
                finally:
                    conn.enable_load_extension(False)
                db.info["vec"] = True
            distance = sa.func.vec_distance_cosine(v.vector, packed(vector))
        else:
            distance = sa.func.cosine_distance(
                v.vector, sa.literal(vector, type_=Vector())
            )
        return dict(
            db.execute(
                sa.select(v.id, distance).where(
                    v.workspace == self.workspace,
                    v.build == build,
                    v.space == space,
                    v.id.in_(ids),
                )
            ).all()
        )
