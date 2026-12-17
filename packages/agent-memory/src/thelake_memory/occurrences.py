"""Source-bound descriptions of events, compiled into RDF and query fields."""

import json
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal as Choice

from pydantic import Field
from pyshacl import validate
from rdflib import BNode, Graph, Literal
from rdflib.namespace import RDF

from .ontology import Closed, Invalid
from .rdf import TIME, Interpretation, S, speaker, turtle

Kind = Choice[
    "statement",
    "move",
    "routine",
    "competition",
    "fundraiser",
    "occurrence",
    "acquisition",
]


class Claim(Closed):
    quote: str = Field(
        min_length=1,
        description="Contiguous verbatim statement including who did what and when, never an isolated noun.",
    )
    kind: Kind = "statement"
    name: str = Field(default="", max_length=180)
    who: str = Field(
        default="",
        max_length=120,
        description="Empty for the speaker. Only a different person’s explicit proper name, never a pronoun, location, time or organization.",
    )
    when: str = Field(
        default="",
        max_length=64,
        description="Verbatim occurrence date within the quote or empty.",
    )


class Plan(Closed):
    focus: Choice["user", "assistant", "both"] = "both"
    mode: Choice["search", "latest", "compare", "count", "total", "elapsed"] = "search"
    kind: Kind = "statement"
    who: str = Field(
        default="",
        max_length=120,
        description="Empty for the speaker. Only a different person’s explicit proper name, never a pronoun, location, time or organization.",
    )
    name: str = Field(default="", max_length=180)
    until: str = Field(default="", max_length=180)
    unit: Choice["days", "weeks"] = "days"


def day(ns):
    return datetime.fromtimestamp(ns // 10**9, UTC).date()


def resolve_date(phrase, reference):
    """A coarse or missing date must not acquire invented precision."""
    text = phrase.strip().casefold()
    if text in ("today", "yesterday"):
        return reference - timedelta(days=int(text == "yesterday"))
    text = re.sub(r"(?<=\d)(st|nd|rd|th)\b", "", text).replace(",", "")
    for fmt in ("%Y-%m-%d", "%B %d %Y", "%b %d %Y", "%B %d", "%b %d"):
        try:
            explicit = "%Y" in fmt
            result = datetime.strptime(
                text if explicit else f"{text} {reference.year}",
                fmt if explicit else fmt + " %Y",
            ).date()
            if not explicit and result > reference:
                result = result.replace(year=result.year - 1)
            return result
        except ValueError:
            continue
    return None


def cadence(quote):
    if re.search(
        r"\b(?:bi[- ]?|semi[- ]?|twice |\d+ times )(?:weekly|daily|monthly)\b",
        quote,
        re.I,
    ):
        return None
    periods = set()
    for expr, code in [
        (r"every (?:other|two|2) weeks?|fortnightly", "P2W"),
        (r"weekly|every week|each week", "P1W"),
        (r"daily|every day", "P1D"),
        (r"monthly|every month", "P1M"),
    ]:
        if re.search(r"\b(?:" + expr + r")\b", quote, re.I):
            periods.add(code)
    return periods.pop() if len(periods) == 1 else None


def amount(quote):
    matches = list(
        re.finditer(
            r"(?<![\w$])\$((?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{1,2})?)(?!\w|[.,]\d)",
            quote,
        )
    )
    if len(matches) != 1:
        return None
    m = matches[0]
    if (
        re.search(
            r"\b(under|up to|below|about|roughly|nearly|almost|approximately|less than|at most|around|between)\s*$|[-~]\s*$",
            quote[: m.start()],
            re.I,
        )
        or re.match(
            r"\s*(?:million|billion|thousand|hundred|trillion|percent|[+%]|[-–]\s*\d)",
            quote[m.end() :],
            re.I,
        )
        or len(m[1]) > 20
    ):
        return None
    lower = bool(
        re.search(r"\b(over|more than|at least)\s*$", quote[: m.start()], re.I)
    )
    return Decimal(m[1].replace(",", "")), lower


def supported(claim):
    """Require explicit lexical support for high-risk subject and event distinctions."""
    q = claim.quote
    if claim.kind == "statement":
        return True
    if re.search(
        r"\b(never|did not|didn.t|not yet|might|would like to|considering)\b", q, re.I
    ):
        return False
    if not claim.who and re.match(r"^(?:she|he|they|her|his|their)\b", q, re.I):
        return False
    if claim.kind == "competition":
        if re.search(
            r"\b(watched|watching|viewed|spectator|cheered|attended)\b", q, re.I
        ):
            return False
        return bool(
            re.search(
                r"\b(?:competi(?:ti(?:on|ve|vely)|ng)|compete[d]?|tournament)\b",
                q,
                re.I,
            )
        )
    if claim.kind == "acquisition":
        return bool(
            re.search(
                r"\b(got|bought|purchased|received|acquired|picked up|was given)\b",
                q,
                re.I,
            )
        )
    if claim.kind == "fundraiser":
        return bool(
            re.search(
                r"\b(?:raised|helped raise|managed to raise|collected)\b", q, re.I
            )
        )
    if claim.kind == "routine":
        return cadence(q) is not None
    return True


def interpret(job, claim):
    ev = job.event
    generated = ev["event_type"] == "message.generated"
    if (
        not isinstance(claim, Claim)
        or not claim.quote.strip()
        or claim.quote not in ev["content"]
    ):
        raise Invalid("missing claim evidence")
    if any(
        v and (not v.strip() or v not in claim.quote)
        for v in (claim.who, claim.name, claim.when)
    ):
        raise Invalid("event field outside source")
    kind = claim.kind
    if kind == "statement":
        if claim.name or claim.who or claim.when:
            raise Invalid("unexpected statement arguments")
    elif generated or not claim.name or not supported(claim):
        raise Invalid("typed events require a user source and a name")
    source_day = day(ev["timestamp_ns"])
    phrase = claim.when
    if not phrase and kind not in ("routine", "statement"):
        relative = re.findall(r"\b(today|yesterday)\b", claim.quote, re.I)
        if len(relative) == 1:
            phrase = relative[0]
    occurred = resolve_date(phrase, source_day)
    if occurred and occurred > source_day:
        raise Invalid("future occurrence")
    graph = Graph()

    def resource(cls, name=""):
        ref = BNode()
        graph.add((ref, RDF.type, cls))
        if name:
            graph.add((ref, S.name, Literal(name)))
        return ref

    root = resource(S.Claim)
    actor = speaker(job.workspace, ev)
    graph.add((actor, RDF.type, S.SoftwareApplication if generated else S.Person))
    graph.add((root, S.author, actor))
    graph.add((root, S.text, Literal(claim.quote)))
    data = dict(
        generated=generated,
        kind=kind,
        name=claim.name,
        who=claim.who,
        day=occurred.isoformat() if occurred else None,
    )
    if kind != "statement":
        person = resource(S.Person, claim.who) if claim.who else actor
        action = kind in ("move", "acquisition")
        if action:
            obj = resource(S.MoveAction if kind == "move" else S.ReceiveAction)
            graph.add((obj, S.agent, person))
            graph.add(
                (
                    obj,
                    S.toLocation if kind == "move" else S.object,
                    resource(S.Place if kind == "move" else S.Thing, claim.name),
                )
            )
        else:
            obj = resource(
                S.SportsEvent if kind == "competition" else S.Event, claim.name
            )
            graph.add((obj, S.attendee, person))
        graph.add((root, S.about, obj))
        if occurred:
            if action:
                moment = resource(TIME.Instant)
                graph.add((obj, TIME.hasTime, moment))
                graph.add((moment, TIME.inXSDDate, Literal(occurred)))
            else:
                graph.add((obj, S.startDate, Literal(occurred)))
        if kind == "routine":
            freq = cadence(claim.quote)
            if not freq:
                raise Invalid("unsupported recurrence")
            cycle = resource(S.Schedule)
            graph.add((obj, S.eventSchedule, cycle))
            graph.add((cycle, S.repeatFrequency, Literal(freq)))
            data["frequency"] = freq
        if kind == "fundraiser":
            money = amount(claim.quote)
            if not money:
                raise Invalid("ambiguous contribution")
            value, lower = money
            node = resource(S.MonetaryAmount)
            graph.add((root, S.about, node))
            graph.add((node, S.currency, Literal("$")))
            graph.add((node, S.minValue if lower else S.value, Literal(value)))
            data.update(amount=str(value), lower=lower)
    valid, _, _ = validate(
        graph,
        shacl_graph=turtle(job.ontology["shapes"]),
        inference="none",
        advanced=False,
    )
    if not valid:
        raise Invalid("SHACL validation failed")
    role = "Assistant (generated)" if generated else "User"
    text = f"[{source_day}] {role}: {claim.quote}"
    return Interpretation(graph, json.dumps(data, sort_keys=True), text, False, False)


def validate_claims(job, proposals):
    records = {}
    for claim in proposals:
        record = interpret(job, claim)
        records.setdefault((record.value, record.description), record)
    return list(records.values())
