"""Trusted RDF profiles. The SQL writer alone mints graph and evidence IRIs."""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from typing import Literal as Choice

from pydantic import model_validator
from pyshacl import validate
from rdflib import BNode, Graph, Literal, Namespace, URIRef
from rdflib.compare import isomorphic
from rdflib.namespace import OWL, RDF, RDFS, SH, SKOS

from .concepts import Concept
from .ontology import Closed, Invalid, digest

S = Namespace("https://schema.org/")
PROV = Namespace("http://www.w3.org/ns/prov#")
TIME = Namespace("http://www.w3.org/2006/time#")


def rdf_profile(definition):
    return definition["specVersion"] == "blackbox.ontology.v2"


def iri(workspace, kind, *parts):
    return URIRef("urn:memory:" + kind + ":" + digest([workspace, *parts]))


def actor_iri(workspace, actor):
    return iri(workspace, "person", actor)


@lru_cache(maxsize=64)
def turtle(text):
    try:
        return Graph().parse(data=text, format="turtle")
    except Exception as exc:
        raise ValueError("invalid profile Turtle") from exc


class Profile(Closed):
    specVersion: Choice["blackbox.ontology.v2"]
    name: str
    version: str
    root: Choice[
        "https://schema.org/WantAction",
        "https://schema.org/Message",
        "https://schema.org/Claim",
    ]
    vocabulary: str
    shapes: str
    concepts: dict[str, Concept] | None = None

    @model_validator(mode="after")
    def validate_documents(self):
        if not self.name.strip() or not self.version.strip():
            raise ValueError("missing profile identity")
        if self.concepts is not None:
            if self.root != str(S.Claim) or not 1 <= len(self.concepts) <= 64:
                raise ValueError(
                    "concepts require a Claim profile with 1 to 64 concepts"
                )
            if any(
                not k.isidentifier() or len(k) > 64 or k == "statement"
                for k in self.concepts
            ):
                raise ValueError("invalid concept key")
        vocabulary = turtle(self.vocabulary)
        for subject, predicate, target in vocabulary:
            if predicate in {
                RDFS.subClassOf,
                RDFS.subPropertyOf,
                OWL.inverseOf,
            } and not (isinstance(subject, URIRef) and isinstance(target, URIRef)):
                raise ValueError("entailments require named classes and properties")
        shapes = turtle(self.shapes)
        if not any(shapes.subjects(SH.targetClass, URIRef(self.root))):
            raise ValueError("a root shape is required")
        if any(
            p in (SH.sparql, SH.js, SH.rule, OWL.imports, SH.select, SH.ask)
            for _, p, _ in shapes
        ):
            raise ValueError("only local SHACL Core constraints are supported")
        return self


@dataclass(frozen=True)
class Request:
    graph: Graph | None
    exclusive: bool = False
    excluded: bool = False


def request_graph(actor, code):
    """Construct one explicitly scoped WantAction per desired flight."""
    g = Graph()
    request, flight, airport = BNode(), BNode(), BNode()
    for triple in [
        (request, RDF.type, S.WantAction),
        (request, S.agent, actor),
        (request, S.object, flight),
        (actor, RDF.type, S.Person),
        (flight, RDF.type, S.Flight),
        (flight, S.departureAirport, airport),
        (airport, RDF.type, S.Airport),
        (airport, S.iataCode, Literal(code)),
    ]:
        g.add(triple)
    return g


CONCEPTS = {
    S.Person,
    S.Place,
    S.City,
    S.Organization,
    S.Event,
    S.Product,
    S.CreativeWork,
    S.Thing,
}


def message_graph(actor, event, mentions=()):
    g = Graph()
    source = BNode()
    sent = datetime.fromtimestamp(event["timestamp_ns"] // 10**9, UTC)
    g.add((source, RDF.type, S.Message))
    g.add((source, S.text, Literal(event["content"])))
    g.add((source, S.dateSent, Literal(sent)))
    g.add((source, S.sender, actor))
    for kind, name in sorted(set(mentions)):
        topic = BNode()
        g.add((source, S.mentions, topic))
        g.add((topic, RDF.type, kind))
        g.add((topic, S.name, Literal(name)))
    g.add(
        (
            actor,
            RDF.type,
            S.Person
            if event["event_type"] == "message.accepted"
            else S.SoftwareApplication,
        )
    )
    return g


def speaker(workspace, event):
    if event["event_type"] == "message.generated":
        return iri(workspace, "assistant", event["user_id"], event["session_id"])
    return actor_iri(workspace, event["user_id"])


def labels(profile):
    vocabulary = turtle(profile["vocabulary"])
    result = {}
    for node, code in vocabulary.subject_objects(S.iataCode):
        for p in [SKOS.prefLabel, SKOS.altLabel]:
            for label in vocabulary.objects(node, p):
                result.setdefault(str(label).casefold(), set()).add(str(code))
    return {
        name: next(iter(values)) for name, values in result.items() if len(values) == 1
    }


def entail(graph, vocabulary):
    """Finite closure of the explicitly installed type, property and inverse edges."""
    inferred = set()
    pending = list(graph)
    while pending:
        s, p, o = pending.pop()
        found = [(s, q, o) for q in vocabulary.objects(p, RDFS.subPropertyOf)]
        if p == RDF.type:
            found.extend((s, p, t) for t in vocabulary.objects(o, RDFS.subClassOf))
        if not isinstance(o, Literal):
            found.extend((o, q, s) for q in vocabulary.objects(p, OWL.inverseOf))
            found.extend((o, q, s) for q in vocabulary.subjects(OWL.inverseOf, p))
        for triple in found:
            if triple not in graph and triple not in inferred:
                if len(inferred) >= 256:
                    raise Invalid("entailment limit exceeded")
                pending.append(triple)
                inferred.add(triple)
    return inferred


@dataclass
class Interpretation:
    graph: Graph
    value: str | None
    description: str
    exclusive: bool
    excluded: bool


def check_shapes(graph, profile):
    valid, _, _ = validate(
        graph,
        shacl_graph=turtle(profile["shapes"]),
        inference="none",
        advanced=False,
    )
    if not valid:
        raise Invalid("SHACL validation failed")


def validate_batch(job, proposals):
    if not isinstance(proposals, list) or len(proposals) > 64:
        raise Invalid("expected a bounded list of graphs")
    if not proposals:
        return []
    profile, event = job.ontology, job.event
    travel = profile["root"] == str(S.WantAction)
    kind = event["event_type"]
    if kind != "message.accepted" and (travel or kind != "message.generated"):
        raise Invalid("unsupported speaker")
    if profile["root"] == str(S.Claim):
        from .occurrences import validate_claims

        return validate_claims(job, proposals)
    actor = speaker(job.workspace, event)
    results = {}
    for proposal in proposals:
        if (
            not isinstance(proposal, Request)
            or type(proposal.exclusive) is not bool
            or type(proposal.excluded) is not bool
        ):
            raise Invalid("invalid proposal")
        graph = proposal.graph
        if graph is None:
            if (
                not travel
                or len(proposals) != 1
                or not proposal.exclusive
                or proposal.excluded
            ):
                raise Invalid("invalid withdrawal")
            return [Interpretation(Graph(), None, "", True, False)]
        if not isinstance(graph, Graph) or not 1 <= len(graph) <= 64:
            raise Invalid("invalid named graph")
        roots = list(graph.subjects(RDF.type, URIRef(profile["root"])))
        if len(roots) != 1:
            raise Invalid("one root per revision required")
        check_shapes(graph, profile)
        if travel:
            codes = list(graph.objects(None, S.iataCode))
            if len(codes) != 1 or not re.fullmatch("[A-Z]{3}", str(codes[0])):
                raise Invalid("expected one IATA airport code")
            value = str(codes[0])
            expected = request_graph(actor, value)
            description = f"Preferred departure airport: {value}"
        else:
            if proposal.exclusive or proposal.excluded:
                raise Invalid("message evidence cannot overwrite another message")
            mentions = []
            for node in graph.objects(roots[0], S.mentions):
                topic = graph.value(node, RDF.type)
                label = str(graph.value(node, S.name) or "")
                if (
                    topic not in CONCEPTS
                    or not label.strip()
                    or label not in event["content"]
                ):
                    raise Invalid("mention outside source")
                mentions.append((topic, label))
            expected = message_graph(actor, event, mentions)
            value = event["event_id"]
            stamp = (
                next(expected.objects(None, S.dateSent))
                .toPython()
                .strftime("%Y-%m-%d %H:%M UTC")
            )
            role = "User" if kind == "message.accepted" else "Assistant (generated)"
            description = f"[{stamp}] {role}: {event['content']}"
        # A shape does not authenticate the actor, source text or additional triples.
        if not isomorphic(graph, expected):
            raise Invalid("graph outside authorized source or shape")
        if value in results or (proposal.excluded and proposal.exclusive):
            raise Invalid("ambiguous or duplicate graph")
        results[value] = Interpretation(
            graph, value, description, proposal.exclusive, proposal.excluded
        )
    if len({r.exclusive for r in results.values()}) > 1:
        raise Invalid("conflicting scope decisions")
    return list(results.values())


def materialize(record, job, rid):
    """Stable identifiers for graph-local resources and scoped airport keys."""
    graph = Graph()
    if record.excluded or record.value is None:
        # A negative decision cites the speaker's statement. It must never
        # assert the corresponding affirmative desire in an RDF export.
        record.graph = message_graph(speaker(job.workspace, job.event), job.event)
        record.description = job.event["content"]
    for s, p, o in record.graph:

        def node(term):
            if not isinstance(term, BNode):
                return term
            if job.ontology.get("concepts"):
                # Each compiled claim uses a distinct stable blank node per role.
                return iri(job.workspace, "node", rid, str(term))
            kind = str(next(record.graph.objects(term, RDF.type)))
            if job.ontology["root"] == str(S.WantAction) and kind == str(S.Airport):
                return iri(job.workspace, "airport", record.value)
            return iri(
                job.workspace,
                "node",
                rid,
                kind,
                str(record.graph.value(term, S.name) or ""),
            )

        graph.add((node(s), p, node(o)))
    if job.ontology["root"] == str(S.Claim):
        check_shapes(graph, job.ontology)
    inferred = entail(graph, turtle(job.ontology["vocabulary"]))
    return graph, inferred
