"""Behavior at the journal, RDF validation and SQL read boundaries."""

import pytest
from rdflib import RDF, Dataset, Namespace, URIRef
from test_store import event

from thelake_memory import Invalid, load_ontology
from thelake_memory.rdf import Request, actor_iri, request_graph

S = Namespace("https://schema.org/")
PROFILE = """
specVersion: blackbox.ontology.v2
name: travel
version: '2'
root: https://schema.org/WantAction
vocabulary: |
  @prefix s: <https://schema.org/> .
  @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
  @prefix owl: <http://www.w3.org/2002/07/owl#> .
  s:Airport rdfs:subClassOf s:Place .
  s:departureAirport owl:inverseOf <urn:test:departures> .
shapes: |
  @prefix s: <https://schema.org/> .
  @prefix sh: <http://www.w3.org/ns/shacl#> .
  [] a sh:NodeShape ; sh:targetClass s:WantAction .
  [] a sh:NodeShape ; sh:targetClass s:Flight ;
    sh:property [ sh:path s:departureAirport ; sh:class s:Airport ;
      sh:minCount 1 ; sh:maxCount 1 ] .
"""


def install(db, pipeline="rdf"):
    return db.install(load_ontology(PROFILE), profile="default", pipeline=pipeline)


def want(db, code="SEA", **kw):
    return Request(request_graph(actor_iri(db.workspace, "a"), code), **kw)


def publish(db, b, n, *requests, **kw):
    db.append([event(n, **kw)])
    db.publish(db.next_job(b), list(requests))


def values(db, **kw):
    return {r["value"]: r["evidence"] for r in db.recall("a", **kw)["items"]}


def test_alternatives_confirmation_scope_and_history(store):
    b = install(store)
    publish(store, b, 1, want(store))
    publish(store, b, 2, want(store, "PDX"))
    publish(store, b, 3, want(store))
    assert values(store) == {"SEA": ["e1", "e3"], "PDX": ["e2"]}
    publish(store, b, 4, want(store, "SFO", exclusive=True), task_id="trip")
    assert values(store, task_id="trip") == {"SFO": ["e4"]}
    assert len(values(store, task_id="other")) == 2
    publish(store, b, 5, want(store, "PDX", exclusive=True))
    assert values(store) == {"PDX": ["e5"]}
    assert values(store, known_at=1) == {"SEA": ["e1"]}
    assert values(store, as_of=250) == {"SEA": ["e1"], "PDX": ["e2"]}
    publish(store, b, 6, Request(None, exclusive=True))
    assert not values(store)
    assert store.recall("a")["withdrawal"] == ["e6"]
    assert len(store.history("s", "a")["items"]) == 6


@pytest.mark.parametrize("before", [True, False])
def test_retracted_correction_replays_and_does_not_leak(store, before):
    b = install(store)
    publish(store, b, 1, want(store))
    store.append([event(2)])
    if not before:
        store.publish(store.next_job(b), [want(store, "PDX", exclusive=True)])
        old = store.recall("a")["items"][0]["id"]
    store.append([event(3, kind="source.retracted", ref="e2")])
    assert values(store) == {"SEA": ["e1"]}
    if not before:
        with pytest.raises(KeyError):
            store.get(old, "a", ["graph"])
    while job := store.next_job(b):
        store.publish(job, [])
    other = install(store, "rebuild")
    while job := store.next_job(other):
        store.publish(job, [] if job.skip else [want(store)])
    store.activate(other)
    assert values(store) == {"SEA": ["e1"]}


def test_graph_expansion_authority_and_support(store):
    b = install(store)
    publish(store, b, 1, want(store))
    publish(store, b, 2, want(store))
    store.append([event(3, kind="source.retracted", ref="e1")])
    assert values(store) == {"SEA": ["e2"]}
    item = store.recall("a", types=[str(S.Place)])["items"][0]
    record = store.get(item["id"], "a", ["graph", "evidence", "derivation"])
    ds = Dataset()
    ds.parse(data=record["graph"], format="trig")
    graph = ds.graph(URIRef(record["graph_iri"]))
    assert len(list(graph.subjects(RDF.type, S.WantAction))) == 1
    assert list(
        ds.default_graph.objects(
            URIRef(record["graph_iri"]),
            URIRef("http://www.w3.org/ns/prov#wasDerivedFrom"),
        )
    )
    assert str(S.Place) in item["inferred_types"]
    assert store.incoming("a", "Airport", "SEA")[0]["id"] == item["id"]
    assert not store.recall("b")["items"]
    with pytest.raises(KeyError):
        store.get(item["id"], "b", ["graph"])


def test_empty_forged_and_invalid_graphs_are_durably_rejected(store):
    b = install(store)
    request = want(store)
    request.graph.remove((None, S.departureAirport, None))
    wrong = want(store)
    wrong.graph.remove((None, S.agent, None))
    wrong.graph.add(
        (
            next(wrong.graph.subjects(RDF.type, S.WantAction)),
            S.agent,
            URIRef("urn:other"),
        )
    )
    double = want(store)
    flight = next(double.graph.subjects(RDF.type, S.Flight))
    double.graph.add((flight, S.departureAirport, URIRef("urn:other")))
    for i, bad in enumerate([wrong, request, double], 1):
        publish(store, b, i, want(store, "PDX"), bad)
        assert not values(store)
    assert len(store.rejections(b)) == 3
    publish(
        store,
        b,
        4,
        Request(request_graph(actor_iri(store.workspace, "b"), "SEA")),
        user_id="b",
    )
    assert store.recall("b", min_commit=4)["items"]
    with pytest.raises(Invalid):
        load_ontology(PROFILE.replace("sh:targetClass", "sh:bogus"))


def test_rdf_vectors_are_ephemeral_and_filtered_before_search(store):
    b = install(store)
    publish(store, b, 1, want(store))
    publish(store, b, 2, want(store, "PDX"), task_id="trip")
    for row in store.missing_vectors(b, "tiny"):
        store.embed(b, row.id, "tiny", [0, 1] if "PDX" in row.content else [1, 0])
    args = dict(vector=[0, 1], space="tiny", query="airport")
    assert store.recall("a", **args)["items"][0]["value"] == "SEA"
    assert store.recall("a", task_id="trip", **args)["items"][0]["value"] == "PDX"
    from thelake_memory import Store

    reopened = Store(store.engine.url, store.workspace)
    try:
        assert reopened.recall("a", **args)["index_status"] == "stale"
    finally:
        reopened.close()


def test_negative_evidence_is_not_a_positive_request(store):
    b = install(store)
    publish(store, b, 1, want(store), want(store, "PDX"))
    publish(
        store,
        b,
        2,
        want(store, excluded=True),
        task_id="trip",
        content="For that trip, not SEA.",
    )
    assert values(store, task_id="trip") == {"PDX": ["e1"]}
    removed = store.get("e2", "a", ["derivation"])["derived"][0]
    item = store.get(removed, "a", ["graph"])
    assert "Preferred departure airport" not in item["content"]
    assert "WantAction" not in item["graph"]
    store.append([event(3, kind="source.retracted", ref="e2", task_id="trip")])
    assert set(values(store, task_id="trip")) == {"SEA", "PDX"}


def test_no_retracted_inputs_or_inconsistent_types(store):
    b = install(store)
    publish(store, b, 1, want(store))
    old = store.recall("a")["items"][0]["id"]
    publish(store, b, 2, want(store, "PDX", exclusive=True))
    store.append([event(3, kind="source.retracted", ref="e1")])
    item = store.recall("a")["items"][0]
    record = store.get(item["id"], "a", ["derivation"])
    assert old not in record["derivation"]["inputs"]
    assert record["type"] == item["type"] == str(S.WantAction)
    store.publish(store.next_job(b), [])
    publish(store, b, 4, Request(None, exclusive=True))
    assert (
        store.recall("a", vector=[1, 0], space="tiny")["answer"]
        == store.recall("a")["answer"]
    )


def test_message_literals_and_speaker_round_trip(store):
    from thelake_memory.rdf import message_graph, speaker

    b = store.install(
        load_ontology(PROFILE.replace("WantAction", "Message")),
        profile="default",
        pipeline="message",
    )
    text = "text " + chr(92) * 2 + '"' + chr(10) + "東京"
    ev = event(1, content=text, kind="message.generated")
    store.append([ev])
    g = message_graph(speaker(store.workspace, ev), ev)
    store.publish(store.next_job(b), [Request(g)])
    item = store.recall("a")["items"][0]
    data = store.get(item["id"], "a", ["graph"])
    ds = Dataset()
    ds.parse(data=data["graph"], format="trig")
    graph = ds.graph(URIRef(data["graph_iri"]))
    assert str(next(graph.objects(None, S.text))) == text
    assert "Assistant (generated)" in item["content"]
    assert not store.history("s", "a")["items"]


def test_messages_do_not_override_unrelated_defaults(store):
    from thelake_memory.rdf import message_graph, speaker

    b = store.install(
        load_ontology(PROFILE.replace("WantAction", "Message")),
        profile="default",
        pipeline="message",
    )
    for i, task in enumerate(["", "trip", "unrelated"], 1):
        ev = event(i, task_id=task, content=f"message {i}")
        store.append([ev])
        store.publish(
            store.next_job(b),
            [Request(message_graph(speaker(store.workspace, ev), ev))],
        )
    assert set(values(store, task_id="trip")) == {"e1", "e2"}


def test_rdf_filtered_search_and_revocable_delegation(store):
    b = install(store)
    publish(store, b, 1, want(store))
    reader = store.reader("guest", delegate="assistant")
    with pytest.raises(KeyError):
        reader.recall("a")
    store.grant("a", "guest", "group1")
    with pytest.raises(KeyError):
        reader.recall("a")
    store.grant("a", "assistant", "task")
    store.grant("a", "guest", "group2")
    store.revoke("a", "guest", "group1")
    result = reader.recall("a", known_at=1)
    rev = result["items"][0]["id"]
    assert reader.get(rev, "a")["value"] == "SEA"
    assert reader.match("a", predicate=str(S.iataCode), literal="SEA") == [rev]
    assert reader.match("a", predicate="urn:test:departures") == [rev]
    assert not reader.match("a", predicate=str(S.iataCode), literal="PDX")
    store.revoke("a", "guest", "group2")
    with pytest.raises(KeyError):
        reader.recall("a", known_at=1)
    with pytest.raises(KeyError):
        reader.get(rev, "a", ["graph"])


def test_faiss_snapshot_recovery_and_filtered_search():
    import faiss
    import numpy as np

    from thelake_memory.search import GraphSearch

    rng = np.random.default_rng(42)
    sample = rng.normal(size=(10000, 4)).astype("float32")
    search = GraphSearch()
    for i, row in enumerate(sample):
        search.add(str(i), row.tolist())
    before = faiss.omp_get_max_threads()
    try:
        faiss.omp_set_num_threads(1)
        snapshot = search.snapshot()
    finally:
        faiss.omp_set_num_threads(before)
    assert snapshot is not None
    restored = GraphSearch.restore(snapshot)
    assert not restored.vectors
    assert set(restored.distances(["2", "5"], sample[2].tolist())) == {"2", "5"}
    ids = [str(i) for i in range(1500)]
    ranked = restored.distances(ids, sample[0].tolist())
    assert set(ranked) == set(ids)
    assert "3000" not in ranked
    with pytest.raises(Invalid):
        GraphSearch.restore(dict(snapshot, artifact=b"invalid"))
    with pytest.raises(Invalid):
        GraphSearch.restore(dict(snapshot, labels=list(reversed(snapshot["labels"]))))


def test_index_publication_restart_and_retraction(store, monkeypatch):
    import faiss

    from thelake_memory import Store, search
    from thelake_memory.rdf import message_graph, speaker

    monkeypatch.setattr(search, "TRAIN_COUNT", 256)
    b = store.install(
        load_ontology(PROFILE.replace("WantAction", "Message")),
        profile="default",
        pipeline="message",
    )
    store.append([event(n, content=f"fact {n}") for n in range(1, 257)])
    assert not store.publish_index(b, "tiny")
    for n in range(1, 257):
        job = store.next_job(b)
        store.publish(
            job,
            [Request(message_graph(speaker(store.workspace, job.event), job.event))],
        )
        (row,) = store.missing_vectors(b, "tiny")
        store.embed(b, row.id, "tiny", [1, n / 256])
    before = faiss.omp_get_max_threads()
    try:
        faiss.omp_set_num_threads(1)
        assert store.publish_index(b, "tiny")
    finally:
        faiss.omp_set_num_threads(before)
    reopened = Store(store.engine.url, store.workspace)
    try:
        assert not reopened.missing_vectors(b, "tiny")
        query = dict(space="tiny", vector=[1, 1], limit=1)
        hit = reopened.recall("a", **query)["items"][0]
        reopened.append([event(257, kind="source.retracted", ref=hit["evidence"][0])])
        assert (
            reopened.recall("a", known_at=256, **query)["items"][0]["id"] != hit["id"]
        )
        reopened.rebuild_index(b, "tiny")
        first = store.missing_vectors(b, "tiny", 1)[0]
        assert store.embed(b, first.id, "tiny", [1, 1])
        assert store.missing_vectors(b, "tiny", 1)[0].id != first.id
    finally:
        reopened.close()


def test_only_named_entailment_targets_are_installable():
    anonymous = PROFILE.replace(
        "s:Airport rdfs:subClassOf s:Place .",
        "s:Airport rdfs:subClassOf [ a owl:Restriction ; owl:onProperty s:iataCode ] .",
    )
    with pytest.raises(Invalid, match="named"):
        load_ontology(anonymous)
