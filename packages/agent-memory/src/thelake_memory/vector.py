"""Revision-bound exact search. Only score IDs selected by the relational snapshot."""

import math
import struct

import sqlalchemy as sa
from pgvector.sqlalchemy import Vector

from .ontology import Invalid
from .rdf import rdf_profile
from .schema import claims, generations, live, spaces, vectors
from .search import GraphSearch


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
    def _generation(self, build, space):
        g = generations.c
        return sa.and_(
            g.workspace == self.workspace, g.build == build, g.space == space
        )

    def _index(self, db, build, space):
        key = build, space
        condition = self._generation(build, space)
        checksum = db.scalar(sa.select(generations.c.checksum).where(condition))
        current = self._indexes.setdefault(key, GraphSearch())
        if checksum == current.checksum:
            return current
        if checksum is None:
            index = GraphSearch()
        else:
            row = db.execute(sa.select(generations).where(condition)).mappings().one()
            index = GraphSearch.restore(row)
        # A reader can still have a snapshot of the previous generation.
        with self._index_lock:
            latest = self._indexes.get(key)
            if latest is current:
                self._indexes[key] = index
            elif latest is not None and latest.checksum == checksum:
                return latest
        return index

    def publish_index(self, build, space):
        """Compare the input cursor and current generation again after training."""
        with self._snapshot() as db:
            state = self._build(db, build)
            if not rdf_profile(state.definition) or state.cursor != self._cursor(db):
                return False
            current = self._index(db, build, space)
            if not current.vectors:
                return False
            c = claims.c
            ids = set(
                db.scalars(
                    sa.select(c.id).where(
                        c.workspace == self.workspace, c.build == build, live
                    )
                )
            )
            with current.lock:
                if ids.difference(current.labels, current.vectors):
                    return False
                # Do not train on retracted records pending in the in-memory batch.
                for rid in set(current.vectors) - ids:
                    del current.vectors[rid]
        snapshot = current.snapshot()
        if not snapshot:
            return False
        trained = GraphSearch.restore(snapshot)
        condition = self._generation(build, space)
        with self.engine.begin() as db:
            if self._cursor(db, lock=True) != state.cursor:
                return False
            if (
                db.scalar(sa.select(generations.c.checksum).where(condition))
                != current.checksum
            ):
                return False
            values = dict(cursor=state.cursor, **snapshot)
            if current.checksum is None:
                db.execute(
                    generations.insert().values(
                        workspace=self.workspace, build=build, space=space, **values
                    )
                )
            else:
                db.execute(generations.update().where(condition).values(**values))
        with self._index_lock:
            self._indexes[build, space] = trained
        return True

    def rebuild_index(self, build, space):
        """Discard a lost or corrupt derived generation. Workers refill from text."""
        with self.engine.begin() as db:
            self._cursor(db, lock=True)
            db.execute(generations.delete().where(self._generation(build, space)))
        with self._index_lock:
            self._indexes.pop((build, space), None)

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
        with self._snapshot() as db:
            if rdf_profile(self._build(db, build).definition):
                rows = db.execute(query.order_by(c.known_from, c.id)).mappings()
                return self._index(db, build, space).missing(rows, limit)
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
            if rdf_profile(self._build(db, build).definition):
                self._index(db, build, space).add(record_id, vector)
                return True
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
        if rdf_profile(self._build(db, build).definition):
            return self._index(db, build, space).distances(ids, vector)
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
