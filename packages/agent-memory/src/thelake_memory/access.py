"""Actor-level grants for trusted applications with authenticated principals."""

from dataclasses import dataclass

import sqlalchemy as sa

from .ontology import Invalid, NotReady
from .schema import grants


@dataclass(frozen=True)
class Reader:
    store: object
    principals: frozenset[str]

    def _authorize(self, actor):
        store = self.store
        g = grants.c
        with store._snapshot() as db:
            cursor = store._cursor(db)
            allowed = set(
                db.scalars(
                    sa.select(g.principal).where(
                        g.workspace == store.workspace,
                        g.actor == actor,
                        g.principal.in_(self.principals),
                    )
                )
            )
            if not self.principals.issubset(allowed | {actor}):
                raise KeyError(actor)
            return cursor

    def _read(self, actor, method, *args, **kwargs):
        cursor = self._authorize(actor)
        result = method(*args, **kwargs)
        # Recheck grants and suppression after ranking and hydration. A change
        # to the journal during this request requires a fresh snapshot.
        if self._authorize(actor) != cursor:
            raise NotReady("journal changed during read")
        return result

    def get(self, record_id, user_id, include=None):
        return self._read(user_id, self.store.get, record_id, user_id, include)

    def recall(self, user_id, **options):
        return self._read(user_id, self.store.recall, user_id, **options)

    def history(self, session_id, user_id, **options):
        return self._read(user_id, self.store.history, session_id, user_id, **options)

    def match(self, user_id, **options):
        return self._read(user_id, self.store.match, user_id, **options)


class Access:
    def reader(self, principal, *, delegate=None):
        if not principal or delegate == "":
            raise Invalid("missing principal")
        return Reader(
            self, frozenset([principal] + ([delegate] if delegate is not None else []))
        )

    def grant(self, actor, principal, via):
        if not all([actor, principal, via]):
            raise Invalid("missing grant identity")
        with self.engine.begin() as db:
            self._ensure(db, grants, actor=actor, principal=principal, via=via)

    def revoke(self, actor, principal, via):
        g = grants.c
        with self.engine.begin() as db:
            db.execute(
                grants.delete().where(
                    g.workspace == self.workspace,
                    g.actor == actor,
                    g.principal == principal,
                    g.via == via,
                )
            )
