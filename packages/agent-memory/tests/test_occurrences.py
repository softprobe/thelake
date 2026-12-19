"""Read claims after a database round trip through the real journal."""

from datetime import UTC, datetime

import pytest
from rdflib import Dataset
from test_store import event

from thelake_memory import load_ontology
from thelake_memory.occurrences import Claim, Plan

PROFILE = """
specVersion: blackbox.ontology.v2
name: facts
version: '1'
root: https://schema.org/Claim
vocabulary: |
  @prefix s: <https://schema.org/> .
  @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
  s:SportsEvent rdfs:subClassOf s:Event .
shapes: |
  @prefix s: <https://schema.org/> .
  @prefix sh: <http://www.w3.org/ns/shacl#> .
  [] a sh:NodeShape ; sh:targetClass s:Claim ;
    sh:property [ sh:path s:text ; sh:minCount 1 ] .
concepts:
  routine:
    type: https://schema.org/Event
    role: https://schema.org/attendee
    periodic: true
    queries: [latest,compare]
    strip_suffix: [sessions]
  move:
    type: https://schema.org/MoveAction
    role: https://schema.org/agent
    label: https://schema.org/toLocation
    target: https://schema.org/Place
    queries: [latest,compare]
  competition:
    type: https://schema.org/SportsEvent
    role: https://schema.org/competitor
    label: https://schema.org/sport
    require: [competed]
    queries: [count]
  fundraiser:
    type: https://schema.org/Event
    role: https://schema.org/attendee
    currency: '$'
    queries: [total]
  acquisition:
    type: https://schema.org/ReceiveAction
    role: https://schema.org/agent
    queries: [elapsed]
  occurrence:
    type: https://schema.org/Event
    role: https://schema.org/attendee
    queries: [elapsed]
"""


@pytest.fixture
def build(store):
    return store.install(load_ontology(PROFILE), profile="default", pipeline="extract")


def stamp(day):
    return int(datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp()) * 10**9


def add(store, build, n, *claims, day="2025-02-01", **kw):
    content = kw.pop("content", " ".join(c.quote for c in claims))
    store.append([event(n, content=content, timestamp_ns=stamp(day) + n, **kw)])
    store.publish(store.next_job(build), list(claims))


def ask(store, mode, kind, **kw):
    return store.reader("a").recall("a", plan=Plan(mode=mode, kind=kind, **kw))[
        "calculation"
    ]


def test_dates_schedules_and_retraction(store, build):
    first = Claim(kind="routine", name="hiking", quote="I go hiking every week")
    second = Claim(kind="routine", name="hiking", quote="I go hiking every other week")
    add(store, build, 1, first)
    add(store, build, 2, second, day="2025-04-06")
    plan = Plan(mode="compare", kind="routine", name="hiking")
    result = store.recall("a", plan=plan)
    calc = result["calculation"]
    assert "weekly" in calc["text"] and "every other week" in calc["text"]
    assert set(calc["sources"]) == {"e1", "e2"}
    assert len(store.recall("a", known_at=1, plan=plan)["items"]) == 1
    assert len(store.recall("a", as_of=stamp("2025-02-05"), plan=plan)["items"]) == 1
    add(store, build, 3, kind="source.retracted", ref="e2")
    assert "every other" not in ask(store, "latest", "routine", name="hiking")["text"]


def test_scoped_moves_and_graph(store, build):
    def move(city):
        return Claim(kind="move", who="Ari", name=city, quote=f"Ari moved to {city}")

    add(store, build, 1, move("Oslo"), day="2025-03-01")
    add(store, build, 2, move("York"))
    add(store, build, 3, move("Lima"), user_id="b")
    add(store, build, 4, move("Rio"), task_id="trip")
    calc = ask(store, "latest", "move", who="Ari")
    assert "Oslo" in calc["text"] and calc["sources"] == ["e1"]
    rev = calc["revisions"][0]
    graph = store.get(rev, "a", ["graph", "evidence"])
    assert "toLocation" in graph["graph"] and "MoveAction" in graph["graph"]
    assert len(Dataset().parse(data=graph["graph"], format="trig"))
    store.grant("a", "other", "group")
    reader = store.reader("other")
    assert (
        reader.recall("a", plan=Plan(mode="latest", kind="move", who="Ari"))[
            "calculation"
        ]
        == calc
    )
    store.revoke("a", "other", "group")
    with pytest.raises(KeyError):
        reader.recall("a", plan=Plan(mode="latest", kind="move", who="Ari"))


def test_total_includes_late_candidates_and_counts_events_once(store, build):
    def raised(name):
        return Claim(
            kind="fundraiser",
            when="today",
            name=name,
            quote=f"I raised $50 for {name} today",
        )

    for n in range(1, 23):
        add(store, build, n, raised(f"Club {n}"))
    add(store, build, 23, raised("Club 1"))
    result = store.recall("a", plan=Plan(mode="total", kind="fundraiser"), limit=1)
    assert len(result["items"]) == 1
    assert "1100" in result["calculation"]["text"]
    assert len(result["calculation"]["sources"]) == 23
    add(store, build, 24, raised("Club 1"), day="2025-02-03")
    assert "1150" in ask(store, "total", "fundraiser")["text"]


def test_elapsed_and_distinct_across_sessions(store, build):
    add(
        store,
        build,
        1,
        Claim(
            kind="occurrence",
            name="Fair",
            when="today",
            quote="I attended the Fair today",
        ),
        Claim(kind="competition", name="running", quote="I competed in running"),
    )
    add(
        store,
        build,
        2,
        Claim(
            kind="occurrence",
            name="Expo",
            when="yesterday",
            quote="I joined Expo yesterday",
        ),
        Claim(kind="competition", name="cycling", quote="I competed in cycling"),
        day="2025-02-24",
        session_id="next",
    )
    calc = ask(store, "elapsed", "occurrence", name="Fair", until="Expo", unit="weeks")
    assert "3 weeks" in calc["text"] and "1 day" in calc["text"]
    assert "2" in ask(store, "count", "competition")["text"]
    add(
        store,
        build,
        3,
        Claim(
            kind="acquisition", name="oven", when="today", quote="I got an oven today"
        ),
    )
    result = store.recall(
        "a",
        as_of=stamp("2025-02-11"),
        plan=Plan(mode="elapsed", kind="acquisition", name="oven"),
    )
    assert "10 days" in result["calculation"]["text"]


def test_reject_unattributed_fact_and_invented_source(store, build):
    claim = Claim(kind="move", who="Ari", name="Rome", quote="Ari moved to Rome")
    add(store, build, 1, claim, kind="message.generated")
    add(store, build, 2, claim, content="Different source")
    add(store, build, 3, claim.model_copy(update={"name": "Berlin"}))
    assert len(store.rejections(build)) == 3 and not store.recall("a")["items"]
    add(store, build, 4, Claim(quote="Consider a walk"), kind="message.generated")
    assert "Assistant" in store.recall("a")["items"][0]["content"]


def test_uncertain_recurrence_and_money():
    from thelake_memory.occurrences import amount, cadence

    for quote in ("bi-weekly", "weekly, now monthly", "twice weekly"):
        assert cadence(quote) is None
    for quote in ("$2 million", "under $100", "about $20", "$3 to $4", "CA$123"):
        assert amount(quote) is None


def test_indistinguishable_contributions_and_unresolved_newer_date(store, build):
    for n, label in enumerate(("morning run", "evening sale"), 1):
        add(
            store,
            build,
            n,
            Claim(
                kind="fundraiser",
                name="Club",
                when="today",
                quote=f"I raised $50 at the {label} for Club today",
            ),
        )
    assert "unknown" in ask(store, "total", "fundraiser")["text"]
    add(
        store,
        build,
        3,
        Claim(
            kind="acquisition",
            name="phone",
            when="yesterday",
            quote="I bought a phone yesterday",
        ),
    )
    add(
        store,
        build,
        4,
        Claim(kind="acquisition", name="phone", quote="I got a newer phone recently"),
    )
    plan = Plan(mode="elapsed", kind="acquisition", name="phone")
    assert "calculation" not in store.recall("a", plan=plan)


def test_computation_respects_character_budget(store, build):
    add(
        store,
        build,
        1,
        Claim(kind="routine", name="rowing", quote="I practice rowing weekly"),
    )
    plan = Plan(mode="latest", kind="routine", name="rowing")
    result = store.recall("a", plan=plan, max_tokens=5)
    assert result["truncated"] and not result["items"] and "calculation" not in result


def test_state_resolution_never_uses_revision_hash_or_newer_default(store, build):
    weekly = Claim(kind="routine", name="rowing", quote="I practice rowing weekly")
    monthly = Claim(kind="routine", name="rowing", quote="I practice rowing monthly")
    add(store, build, 1, monthly, task_id="camp")
    add(store, build, 2, weekly)
    plan = Plan(mode="latest", kind="routine", name="rowing")
    assert store.recall("a", task_id="camp", plan=plan)["calculation"]["sources"] == [
        "e1"
    ]
    add(store, build, 3, weekly, monthly)
    assert "unknown" in store.recall("a", plan=plan)["calculation"]["text"]


def test_incomplete_evidence_must_not_prove_participation(store, build):
    add(store, build, 1, Claim(kind="competition", name="golf", quote="golf matches"))
    assert store.rejections(build)
    assert not store.recall("a")["items"]


def test_relative_dates_and_recurring_activity_labels(store, build):
    add(
        store,
        build,
        1,
        Claim(kind="routine", name="yoga sessions", quote="my monthly yoga sessions"),
    )
    add(store, build, 2, Claim(kind="routine", name="yoga", quote="I do yoga weekly"))
    assert ask(store, "compare", "routine", name="yoga")["sources"] == ["e1", "e2"]
    add(
        store,
        build,
        3,
        Claim(kind="acquisition", name="tent", quote="I got my tent yesterday"),
    )
    res = store.recall(
        "a",
        as_of=stamp("2025-02-03"),
        plan=Plan(mode="elapsed", kind="acquisition", name="tent"),
    )
    assert "3 days" in res["calculation"]["text"]


def test_endpoint_labels_cannot_share_a_generic_occurrence(store, build):
    add(
        store,
        build,
        1,
        Claim(
            kind="occurrence",
            name="Festival",
            quote="I attended the Festival today",
            when="today",
        ),
    )
    for a, b in [("Spring Festival", "Autumn Festival"), ("Festival", "Festival")]:
        plan = Plan(mode="elapsed", kind="occurrence", name=a, until=b)
        assert "calculation" not in store.recall("a", plan=plan)
