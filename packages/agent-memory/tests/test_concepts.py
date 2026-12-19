"""A private vocabulary must work without editing the engine."""

import json

import pytest
from test_store import event

from thelake_memory import Conflict, Invalid, load_ontology
from thelake_memory.occurrences import Claim, Plan

PROFILE = """
specVersion: blackbox.ontology.v2
name: receipts
version: '1'
root: https://schema.org/Claim
vocabulary: |
  <urn:acme:Posted> <http://www.w3.org/2000/01/rdf-schema#subClassOf> <https://schema.org/Action> .
shapes: |
  @prefix s: <https://schema.org/> .
  @prefix sh: <http://www.w3.org/ns/shacl#> .
  [] a sh:NodeShape ; sh:targetClass s:Claim ;
    sh:property [ sh:path s:text ; sh:minCount 1 ] .
concepts:
  posted:
    type: urn:acme:Posted
    role: https://schema.org/agent
    label: urn:acme:receipt
    fields: {vendor: 'urn:acme:vendor'}
    currency: USD
    identity: name
    queries: [total, count]
    require: [posted]
    guidance: Only settled payments.
"""


def install(store, profile=PROFILE):
    return store.install(load_ontology(profile), profile="default", pipeline="test")


def receipt(store, build, n, code, price="12.50", **kw):
    text = f"I posted {code} for USD {price} to Acme"
    store.append([event(n, content=text, **kw)])
    proposal = Claim(kind="posted", name=code, quote=text, fields={"vendor": "Acme"})
    store.publish(store.next_job(build), [proposal])


def test_identity_totals_scope_and_evidence(store):
    b = install(store)
    receipt(store, b, 1, "INV-1")
    receipt(store, b, 2, "INV-1")
    receipt(store, b, 3, "INV-2")
    receipt(store, b, 4, "INV-3", task_id="other")
    receipt(store, b, 5, "INV-4", user_id="b")
    plan = Plan(kind="posted", mode="total")

    def ask(**options):
        return store.reader("a").recall("a", plan=plan, **options)["calculation"]

    assert "USD 25.00" in ask(limit=1)["text"]
    assert set(ask()["sources"]) == {"e1", "e2", "e3"}
    assert "USD 12.50" in ask(as_of=205)["text"]
    assert "USD 12.50" in ask(known_at=2)["text"]
    ids = store.match("a", predicate="urn:acme:vendor", literal="Acme")
    assert len(ids) == 3
    obj = store.get(ids[0], "a", ["graph", "evidence"])
    assert "Posted" in obj["graph"] and "Action" in obj["graph"]
    assert json.loads(obj["value"])["fields"] == {"vendor": "Acme"}
    receipt(store, b, 6, "INV-1", "70")
    assert "unknown" in ask()["text"].lower()
    store.append([event(7, kind="source.retracted", ref="e6")])
    assert "USD 25.00" in ask()["text"]
    for p in [Plan(kind="posted", mode="latest"), Plan(kind="unknown", mode="count")]:
        with pytest.raises(Invalid):
            store.recall("a", plan=p)


def test_contract_versions_replay_and_rejected_fields(store):
    b = install(store)
    with pytest.raises(Conflict):
        install(store, PROFILE.replace("settled", "confirmed"))
    nxt = install(store, PROFILE.replace("version: '1'", "version: '2'"))
    assert nxt != b and not store.is_active(nxt)
    text = "I posted TX1 for USD 20 to Jules"
    for n, change in enumerate(
        [
            dict(fields={"vendor": "not in source"}),
            dict(fields={"forged": "Jules"}),
            dict(kind="other"),
            dict(kind="statement", name="", fields={"vendor": "Jules"}),
            dict(quote="I posted TX1 for EUR 20 to Jules"),
        ],
        1,
    ):
        args = {"quote": text, "name": "TX1", "kind": "posted"} | change
        store.append([event(n, content=args["quote"])])
        store.publish(store.next_job(b), [Claim(**args)])
    assert len(store.rejections(b)) == 5
    assert store.recall("a")["items"] == []


@pytest.mark.parametrize(
    "bad",
    [
        ("urn:acme:receipt", "relative"),
        ("urn:acme:vendor", "https://schema.org/author"),
        ("vendor:", "day:"),
        ("currency: USD", "currency: ''"),
        ("posted:", "statement:"),
    ],
)
def test_reject_invalid_contracts(bad):
    with pytest.raises(Invalid):
        load_ontology(PROFILE.replace(*bad))


def test_total_distinguishes_reports_and_rejects_unsupported_filters(store):
    b = install(store)
    receipt(store, b, 1, "TX-10")
    receipt(store, b, 2, "TX-10", task_id="trip")
    calc = store.recall("a", task_id="trip", plan=Plan(mode="total", kind="posted"))[
        "calculation"
    ]
    assert "USD 12.50" in calc["text"] and calc["sources"] == ["e1", "e2"]
    for options in ({"focus": "assistant"}, {"name": "TX-10"}, {"until": "TX-20"}):
        with pytest.raises(Invalid):
            store.recall("a", plan=Plan(mode="total", kind="posted", **options))


@pytest.mark.parametrize(
    "text",
    [
        "I posted TX-101 for USD 10",
        "I have not posted TX-1 for USD 10",
        "I posted TX-1 for USD 10 to 20",
    ],
)
def test_invalid_amount_or_id(store, text):
    b = install(store)
    store.append([event(1, content=text)])
    store.publish(store.next_job(b), [Claim(kind="posted", name="TX-1", quote=text)])
    assert store.rejections(b)


@pytest.mark.parametrize("bad", ["_id", "model_dump", "model_config"])
def test_reserved_dynamic_fields(bad):
    with pytest.raises(Invalid):
        load_ontology(PROFILE.replace("vendor:", bad + ":"))


@pytest.mark.parametrize(
    ("name", "extra"),
    [
        ("TX-101 for", ""),
        ("TX-101 for USD 10.00", ""),
        ("TX-101", " to Abel and USD -5 to Bob"),
        ("TX-101", " and USD 11.999"),
        ("TX-101", " or 20.00"),
        ("TX-101", " and EUR -5"),
        ("TX-101", " or $5"),
        ("TX-101", "/20.00"),
        ("TX-101", ", reimbursed 10 EUR"),
    ],
)
def test_single_id_and_amount(store, name, extra):
    profile = PROFILE.replace(
        "identity: name", "identity: name\n    identifier_prefix: TX-"
    )
    b = install(store, profile)
    text = "I posted TX-101 for USD 10.00" + extra
    store.append([event(1, content=text)])
    store.publish(store.next_job(b), [Claim(kind="posted", name=name, quote=text)])
    assert store.rejections(b)


def test_exact_identity_consistent_across_operators(store):
    b = install(store, PROFILE.replace("[total, count]", "[total, count, compare]"))
    receipt(store, b, 1, "TX-JD")
    receipt(store, b, 2, "TX-jd")
    plan = Plan(kind="posted", mode="compare")
    text = store.recall("a", plan=plan)["calculation"]["text"]
    assert "TX-JD" in text and "TX-jd" in text
    with pytest.raises(Invalid):
        store.recall("a", plan=plan.model_copy(update={"who": "."}))


def test_equal_rdf_classes_do_not_collapse_distinct_roles(store):
    from rdflib import Dataset, URIRef

    same = PROFILE.replace("urn:acme:Posted", "https://schema.org/MonetaryAmount")
    b = install(store, same)
    receipt(store, b, 1, "TX-40")
    (rid,) = store.match("a", predicate="urn:acme:vendor", literal="Acme")
    obj = store.get(rid, "a", ["graph"])
    ds = Dataset()
    ds.parse(data=obj["graph"], format="trig")
    graph = ds.graph(URIRef(obj["graph_iri"]))
    assert len(set(graph.objects(None, URIRef("https://schema.org/about")))) == 2


@pytest.mark.parametrize("kind", ["IRI", "BlankNode"])
def test_shapes_apply_to_stored_identifiers(store, kind):
    shape = f"sh:path s:about ; sh:nodeKind sh:{kind}"
    b = install(store, PROFILE.replace("sh:path s:text", shape))
    receipt(store, b, 1, "INV-1")
    assert bool(store.rejections(b)) == (kind == "BlankNode")
    assert bool(store.recall("a")["items"]) == (kind == "IRI")
