"""Exercise the same storage contract over both backends."""

import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from thelake_memory import Conflict, Invalid, NotReady, Store, load_ontology

SCHEMA = """
name: travel
version: '1'
entities:
  Person: {key: [id], properties: {id: string}}
  Airport: {key: [iata], properties: {iata: string}}
relations:
  airport: {from: Person, to: Airport, qualifiers: {task_id: string}}
  count: {from: Person, to: integer}
"""


def event(n, content="SEA", kind="message.accepted", **kw):
    return dict(
        {
            "event_id": f"e{n}",
            "user_id": "a",
            "session_id": "s",
            "task_id": "",
            "content": content,
            "attributes": {},
            "event_type": kind,
            "ref": "",
            "timestamp_ns": n * 100,
            "trace_id": "tr",
            "span_id": "s",
            "signal": "log",
        },
        **kw,
    )


@pytest.fixture(
    params=["sqlite"] + (["postgres"] if os.getenv("MEMORY_TEST_POSTGRES") else [])
)
def store(request, tmp_path):
    url = (
        os.environ["MEMORY_TEST_POSTGRES"]
        if request.param == "postgres"
        else f"sqlite:///{tmp_path}/test.db"
    )
    s = Store(url, uuid.uuid4().hex)
    yield s
    s.close()


def install(s, config="p1"):
    return s.install(load_ontology(SCHEMA), profile="default", pipeline=config)


def process(s, b, val):
    job = s.next_job(b)
    assert job
    return s.publish(
        job,
        [{"op": "set", "predicate": "airport", "value": val}]
        if val
        else [{"op": "withdraw", "predicate": "airport"}],
    )


def test_manifest_versions(store):
    b = install(store)
    assert install(store) == b
    with pytest.raises(Conflict):
        store.install(
            load_ontology(SCHEMA.replace("integer", "string")),
            profile="default",
            pipeline="p1",
        )
    for bad in [
        SCHEMA.replace("to: Airport", "to: Missing"),
        SCHEMA + "\nname: another",
        SCHEMA.replace("key: [id]", "key: [bad]"),
    ]:
        with pytest.raises(Invalid):
            load_ontology(bad)


def test_delivery_snapshot_retry_isolation(store):
    s = store
    assert s.append([event(1), event(2, "reply", "message.generated")]) == 2
    assert s.append([event(1, trace_id="retry", timestamp_ns=222)]) == 2
    with pytest.raises(Conflict):
        s.append([event(3), event(1, "other")])
    assert s.history("s", "a")["commit"] == 2
    s.append([event(4, "", "message.delivered", user_id="b", ref="e2")])
    assert [m["id"] for m in s.history("s", "a")["items"]] == ["e1"]
    s.append([event(5, "", "message.delivered", ref="e2"), event(6, "ok")])
    assert [m["id"] for m in s.history("s", "a", snapshot=3)["items"]] == ["e1"]
    p = s.history("s", "a", limit=1)
    assert p["items"][0]["id"] == "e6"
    assert (
        s.history("s", "a", before=p["before"], snapshot=p["commit"])["items"][-1][
            "content"
        ]
        == "reply"
    )
    with pytest.raises(NotReady):
        s.history("s", "a", min_commit=9)
    with pytest.raises(KeyError):
        s.get("e1", "b")


def test_atomic_publish_replay_and_history(store):
    s = store
    b = install(s)
    s.append(
        [
            event(1),
            event(2, "PDX", task_id="t"),
            event(3, "SFO", task_id="t"),
            event(4, "forget", task_id="t"),
        ]
    )
    job = s.next_job(b)
    with pytest.raises(NotReady):
        s.recall("a", min_commit=1)
    with pytest.raises(Invalid):
        s.publish(
            job,
            [
                {"op": "set", "predicate": "airport", "value": "SEA"},
                {"op": "set", "predicate": "count", "value": True},
            ],
        )
    assert s.next_job(b).cursor == job.cursor
    process(s, b, "SEA")
    with pytest.raises(Conflict):
        s.publish(job, [])
    process(s, b, "PDX")
    old = s.recall("a", task_id="t")["items"][0]
    assert old["value"] == "PDX" and old["evidence"] == ["e2"]
    assert s.recall("a", task_id="u")["items"][0]["value"] == "SEA"
    assert s.recall("a", query="SEA", task_id="t")["items"] == []
    process(s, b, "SFO")
    assert s.recall("a", task_id="t", known_at=2)["items"][0]["value"] == "PDX"
    assert s.recall("a", task_id="t", as_of=250)["items"][0]["value"] == "PDX"
    assert s.recall("a", task_id="t")["items"][0]["value"] == "SFO"
    process(s, b, None)
    assert s.recall("a", task_id="t")["items"][0]["value"] == "SEA"
    assert s.recall("b")["items"] == []
    assert s.get(old["id"], "a", include=["evidence"])["sources"][0]["event_id"] == "e2"
    assert s.next_job(b) is None
    new = install(s, "p2")
    with pytest.raises(NotReady):
        s.activate(new)
    while job := s.next_job(new):
        s.publish(job, [])
    s.activate(new)
    assert s.recall("a")["items"] == []
    s.activate(b)
    assert s.recall("a")["items"][0]["value"] == "SEA"


def test_race_and_restart(store):
    s = store
    b = install(s)
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda i: s.append([event(i)]), [1, 2, 3, 4] * 2))
    job = s.next_job(b)

    def attempt(_):
        try:
            s.publish(job, [])
            return True
        except Conflict:
            return False

    with ThreadPoolExecutor(2) as pool:
        assert sum(pool.map(attempt, range(2))) == 1
    s.engine.dispose()
    assert s.next_job(b).cursor == 2
    assert s.history("s", "a")["commit"] == 4


def test_vectors(store):
    s = store
    b = install(s)
    s.append([event(1), event(2, "PDX")])
    process(s, b, "SEA")
    first = s.recall("a")["items"][0]
    s.embed(b, first["id"], "tiny", [0.0, 1.0])
    assert (
        s.recall("a", vector=[0.0, 1.0], space="tiny")["items"][0]["id"] == first["id"]
    )
    assert s.recall("b", vector=[0.0, 1.0], space="tiny")["items"] == []
    process(s, b, "PDX")
    lag = s.recall("a", vector=[0.0, 1.0], space="tiny")
    assert lag["index_status"] == "stale" and lag["missing_vectors"] == 1
    assert lag["items"][0]["distance"] is None and lag["items"][0]["value"] == "PDX"
    assert not s.embed(b, first["id"], "tiny", [1, 0])
    assert s.recall("a", max_tokens=1)["truncated"]
    assert s.recall("a", query="PDX")["profile"] == "default"
    with pytest.raises(Invalid):
        s.recall("a", vector=[0.0, 1.0, 0.0], space="tiny")


def test_parallel_bootstrap(tmp_path):
    url = f"sqlite:///{tmp_path}/cold.db"

    def connect(_):
        s = Store(url, "shared")
        try:
            return s.history("s", "a")["commit"]
        finally:
            s.close()

    with ThreadPoolExecutor(6) as pool:
        assert list(pool.map(connect, range(12))) == [0] * 12


def test_workspace_and_impact(store):
    other = Store(store.engine.url, uuid.uuid4().hex)
    try:
        b = install(store)
        assert install(other) == b
        for s, name in [(store, "SEA"), (other, "ORD")]:
            s.append([event(1, name)])
            process(s, b, name)
        first = store.recall("a")["items"][0]
        assert store.get("e1", "a", ["derivation"])["derived"] == [first["id"]]
        assert other.recall("a")["items"][0]["value"] == "ORD"
        assert (
            other.get(first["id"], "a", ["evidence"])["sources"][0]["content"] == "ORD"
        )
    finally:
        other.close()


def test_source_retracted_during_inference(store):
    s = store
    b = install(s)
    s.append([event(1), event(2, "PDX")])
    process(s, b, "SEA")
    old = s.recall("a")["items"][0]
    s.embed(b, old["id"], "vec", [0.0, 1.0])
    pending = s.next_job(b)
    with pytest.raises(Invalid):
        s.append([event(3, "", "source.retracted", ref="e1", user_id="b")])
    s.append(
        [
            event(3, "", "source.retracted", ref="e1"),
            event(4, "", "source.retracted", ref="e2"),
        ]
    )
    with pytest.raises(Conflict):
        s.publish(pending, [{"op": "set", "predicate": "airport", "value": "PDX"}])
    assert not s.recall("a", known_at=1, vector=[0.0, 1.0], space="vec")["items"]
    assert not s.history("s", "a", snapshot=2)["items"]
    for key in ["e1", "e2", old["id"]]:
        with pytest.raises(KeyError):
            s.get(key, "a", ["evidence"])
    assert not s.missing_vectors(b, "another")
    for build in (b, install(s, "rebuild")):
        while s.process_one(build, None):
            pass
        s.activate(build)
        assert not s.recall("a")["items"]


def test_scoped_source_search(store):
    s = store
    s.append(
        [
            event(1),
            event(2, "PDX", task_id="t"),
            event(3, "SFO", "message.generated"),
            event(4, "ORD", user_id="b"),
        ]
    )
    assert [r["id"] for r in s.recall("a", profile="simple", task_id="t")["items"]] == [
        "e2",
        "e1",
    ]
    assert s.recall("a", profile="simple", query="sea")["items"][0]["id"] == "e1"
    assert not s.recall("a", profile="simple", query="PDX")["items"]
    s.append([event(5, "", "message.delivered", ref="e3")])
    assert s.recall("a", profile="simple", query="SFO")["items"][0]["id"] == "e3"
    assert not s.recall("a", profile="simple", query="SFO", known_at=4)["items"]


def test_hold_revision_inputs(store):
    s = store
    b = install(s)
    s.append([event(1), event(2, "PDX"), event(3, "NRT")])
    process(s, b, "SEA")
    old = s.recall("a")["items"][0]
    process(s, b, "PDX")
    new = s.recall("a")["items"][0]
    assert s.get(new["id"], "a", ["derivation"])["derivation"]["inputs"] == [old["id"]]
    assert s.incoming("a", "Airport", "PDX")[0]["id"] == new["id"]
    assert s.incoming("b", "Airport", "PDX") == []
    process(s, b, "NRT")
    assert not s.incoming("a", "Airport", "PDX")


def test_nanosecond_cutoff(store):
    ns = 1_800_000_000_123_456_789
    store.append([event(1, timestamp_ns=ns)])
    assert store.recall("a", profile="simple", as_of=ns - 1)["items"] == []
    assert store.recall("a", profile="simple", as_of=ns)["items"][0]["id"] == "e1"
