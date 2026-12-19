"""Source-bound descriptions of events, compiled into RDF and query fields."""

import json
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal as Choice

from pydantic import Field
from rdflib import BNode, Graph, Literal, URIRef
from rdflib.namespace import RDF

from .ontology import Closed, Invalid
from .rdf import TIME, Interpretation, S, speaker


class Claim(Closed):
    fields: dict[str, str] = Field(default_factory=dict, max_length=16)
    quote: str = Field(
        min_length=1,
        description="Contiguous verbatim statement including who did what and when, never an isolated noun.",
    )
    kind: str = Field(default="statement", min_length=1, max_length=64)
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
    kind: str = Field(default="statement", min_length=1, max_length=64)
    who: str = Field(
        default="",
        max_length=120,
        description="Empty for the speaker. Only a different person’s explicit proper name, never a pronoun, location, time or organization.",
    )
    name: str = Field(default="", max_length=180)
    until: str = Field(default="", max_length=180)
    unit: Choice["days", "weeks"] = "days"


def allowed(plan, concept):
    if not concept or plan.focus == "assistant" or plan.mode not in concept["queries"]:
        return False
    if plan.who and not re.search(r"\w", plan.who):
        return False
    if plan.mode in ("count", "total"):
        return not plan.name and not plan.until
    if plan.mode == "elapsed":
        return bool(plan.name.strip())
    return not plan.until and bool(plan.name.strip()) == concept["periodic"]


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


def amount(quote, currency="$"):
    prefix = r"\$" if currency == "$" else re.escape(currency) + r"\s+"
    if currency == "$":
        if quote.count("$") != 1:
            return None
    else:
        markers = re.findall(r"\b[A-Z]{3}\b(?=\s+[-+~.\d])|[$€£¥]", quote)
        if (
            markers != [currency]
            or re.search(r"\d\s+[A-Z]{3}\b", quote)
            or len(re.findall(r"\b" + currency + r"\b", quote)) != 1
        ):
            return None
    matches = list(
        re.finditer(
            r"(?<![\w$])"
            + prefix
            + r"((?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{1,2})?)(?!\w|[.,]\d)",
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
            r"\s*(?:million|billion|thousand|hundred|trillion|percent|[+%]|(?:to|through|or|and|[-–/])\s*\d)",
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


def supported(claim, concept):
    """Check evidence again in the writer, including direct Store.publish calls."""
    if not concept or not claim.name.strip():
        return False
    if claim.who and not re.search(r"\w", claim.who):
        return False
    q = claim.quote
    if concept["identity"] == "name":
        prefix = concept.get("identifier_prefix", "")
        if (
            not claim.name.startswith(prefix)
            or (
                prefix
                and not re.fullmatch(
                    r"[A-Za-z0-9_]+(?:[./-][A-Za-z0-9_]+)*", claim.name[len(prefix) :]
                )
            )
            or not re.search(
                r"(?<![\w/-])" + re.escape(claim.name) + r"(?![\w/-]|\.\w)", q
            )
        ):
            return False
    if re.search(
        r"\b(never|not|haven.t|hasn.t|didn.t|might|would like to|considering)\b",
        q,
        re.I,
    ):
        return False
    if not claim.who and re.match(r"^(?:she|he|they|her|his|their)\b", q, re.I):
        return False

    def mentioned(terms):
        return any(
            re.search(r"(?<!\w)" + re.escape(term) + r"(?!\w)", q, re.I)
            for term in terms
        )

    if (concept["require"] and not mentioned(concept["require"])) or mentioned(
        concept["exclude"]
    ):
        return False
    if concept["periodic"] and not cadence(q):
        return False
    if concept.get("currency") and not amount(q, concept["currency"]):
        return False
    return all(
        k in concept["fields"] and v.strip() and v in q for k, v in claim.fields.items()
    )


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
    concept = job.ontology.get("concepts", {}).get(kind)
    if kind == "statement":
        if claim.name or claim.who or claim.when or claim.fields:
            raise Invalid("unexpected statement arguments")
    elif generated or not supported(claim, concept):
        raise Invalid("typed events require a user source and a name")
    source_day = day(ev["timestamp_ns"])
    phrase = claim.when
    if not phrase and concept and not concept["periodic"]:
        relative = re.findall(r"\b(today|yesterday)\b", claim.quote, re.I)
        if len(relative) == 1:
            phrase = relative[0]
    occurred = resolve_date(phrase, source_day)
    if occurred and occurred > source_day:
        raise Invalid("future occurrence")
    graph = Graph()

    def resource(role, cls, name=""):
        ref = BNode(role)
        graph.add((ref, RDF.type, cls))
        if name:
            graph.add((ref, S.name, Literal(name)))
        return ref

    root = resource("claim", S.Claim)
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
        person = resource("subject", S.Person, claim.who) if claim.who else actor
        obj = resource("instance", URIRef(concept["type"]))
        graph.add((obj, URIRef(concept["role"]), person))
        label = (
            resource("target", URIRef(concept["target"]), claim.name)
            if concept.get("target")
            else Literal(claim.name)
        )
        graph.add((obj, URIRef(concept["label"]), label))
        if claim.fields:
            data["fields"] = claim.fields
            for key, value in claim.fields.items():
                graph.add((obj, URIRef(concept["fields"][key]), Literal(value)))
        graph.add((root, S.about, obj))
        if occurred:
            if concept["time"] == "instant":
                moment = resource("time", TIME.Instant)
                graph.add((obj, TIME.hasTime, moment))
                graph.add((moment, TIME.inXSDDate, Literal(occurred)))
            else:
                graph.add((obj, S.startDate, Literal(occurred)))
        if concept["periodic"]:
            freq = cadence(claim.quote)
            if not freq:
                raise Invalid("unsupported recurrence")
            cycle = resource("schedule", S.Schedule)
            graph.add((obj, S.eventSchedule, cycle))
            graph.add((cycle, S.repeatFrequency, Literal(freq)))
            data["frequency"] = freq
        if currency := concept.get("currency"):
            money = amount(claim.quote, currency)
            if not money:
                raise Invalid("ambiguous contribution")
            value, lower = money
            node = resource("amount", S.MonetaryAmount)
            graph.add((root, S.about, node))
            graph.add((node, S.currency, Literal(currency)))
            graph.add((node, S.minValue if lower else S.value, Literal(value)))
            data.update(currency=currency, amount=str(value), lower=lower)
    role = "Assistant (generated)" if generated else "User"
    text = f"[{source_day}] {role}: {claim.quote}"
    return Interpretation(graph, json.dumps(data, sort_keys=True), text, False, False)


def validate_claims(job, proposals):
    records = {}
    for claim in proposals:
        record = interpret(job, claim)
        records.setdefault((record.value, record.description), record)
    return list(records.values())
