"""Deterministic calculations over eligible, source-backed event revisions."""

import json
import re
from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal
from itertools import groupby

from .occurrences import Plan, allowed, day
from .ontology import Invalid


def norm(name):
    return " ".join(re.findall(r"\w+", name.casefold()))


def calculation(rows, plan, as_of, definition):
    if not isinstance(plan, Plan):
        raise Invalid("invalid event query")
    concept = definition.get("concepts", {}).get(plan.kind)
    if plan.kind != "statement" and not concept:
        raise Invalid("undeclared concept")
    if plan.mode == "search":
        return None
    if not allowed(plan, concept):
        raise Invalid("undeclared query")

    def label(name):
        if concept["identity"] == "name":
            return name.strip()
        key = norm(name)
        for prefix in concept["strip_prefix"]:
            key = key.removeprefix(norm(prefix) + " ")
        for suffix in concept["strip_suffix"]:
            key = key.removesuffix(" " + norm(suffix))
        return concept["aliases"].get(key, key)

    entries = []
    for r in sorted(rows, key=lambda r: (r["valid_from"], r["known_from"], r["id"])):
        v = json.loads(r["value"])
        if v["kind"] == plan.kind and norm(v["who"]) == norm(plan.who):
            entries.append((v, r))

    def result(text, chosen):
        return dict(
            text=text,
            sources=list(dict.fromkeys(r["evidence"][0] for _, r in chosen)),
            revisions=[r["id"] for _, r in chosen],
        )

    if not entries:
        return None
    if plan.mode == "count":
        values = {label(v["name"]): v["name"] for v, _ in entries}
        return result(
            f"{len(values)} distinct {plan.kind} labels: " + ", ".join(values.values()),
            entries,
        )
    if plan.mode == "total":
        unit = concept["currency"]
        exact = concept["identity"] == "name"
        groups = defaultdict(list)
        for v, r in entries:
            if v.get("currency") != unit:
                return result("Conflicting units. Total unknown.", entries)
            groups[("" if exact else r["task_id"], label(v["name"]))].append((v, r))
        total = Decimal(0)
        lower = False
        count = 0
        ambiguous = False
        for observations in groups.values():
            if exact:
                amounts = {Decimal(v["amount"]) for v, _ in observations}
                if len(amounts) != 1 or any(v["lower"] for v, _ in observations):
                    return result(
                        "Conflicting or imprecise amounts. Total unknown.", entries
                    )
                total += amounts.pop()
                count += 1
                continue
            # Repeated support for a label is not proof of a second event.
            days = {v["day"] for v, _ in observations if v["day"]}
            if len(days) > 1 and any(not v["day"] for v, _ in observations):
                return result("Unknown total: unresolved event dates.", entries)
            by_date = defaultdict(list)
            for v, r in observations:
                by_date[v["day"] or next(iter(days), None)].append((v, r))
            for group in by_date.values():
                amounts = {Decimal(v["amount"]) for v, _ in group}
                quotes = {r["content"].split("] User: ", 1)[-1] for _, r in group}
                if len(amounts) != 1:
                    return result(
                        "Conflicting amounts. An exact total is unknown.", entries
                    )
                ambiguous |= len(quotes) > 1
                total += amounts.pop()
                count += 1
                lower |= any(v["lower"] for v, _ in group)
        if ambiguous:
            return result(
                f"Exact total unknown. At least {unit} {total} was reported across {count} distinct label/date groups. Some reports may describe the same event.",
                entries,
            )
        return result(
            f"Reported total: {'at least ' if lower else ''}{unit} {total} across {count} event{'s' if count != 1 else ''}.",
            entries,
        )

    def named(name):
        key = label(name)
        return [(v, r) for v, r in entries if key and label(v["name"]) == key]

    if plan.mode in ("compare", "latest"):
        candidates = named(plan.name) if concept["periodic"] else entries
        scoped = [pair for pair in candidates if pair[1]["task_id"]]
        states = []
        for _, batch in groupby(
            scoped or candidates, key=lambda pair: pair[1]["known_from"]
        ):
            alternatives = list(batch)
            keys = {v.get("frequency", label(v["name"])) for v, _ in alternatives}
            if len(keys) > 1:
                return result(
                    "Conflicting states within a report. Current state unknown.",
                    alternatives,
                )
            key = keys.pop()
            if not states or states[-1][0] != key:
                states.append((key, []))
            states[-1][1].extend(alternatives)
        if not states:
            return None
        selected = states[-2:] if plan.mode == "compare" else states[-1:]

        def describe(v, r):
            freq = {
                "P1W": "weekly",
                "P2W": "every other week",
                "P1D": "daily",
                "P1M": "monthly",
            }
            if concept["periodic"]:
                return f"{v['name']} {freq[v['frequency']]} ({r['content']})"
            return f"{v['who'] or 'User'} reported {v['name']} (reported {day(r['valid_from'])})"

        texts = [describe(*group[-1]) for _, group in selected]
        current = "Current: " + texts[-1]
        if plan.mode == "compare":
            current = (
                "Previously: "
                + (texts[0] if len(texts) > 1 else "unknown")
                + ". "
                + current
            )
        return result(current, [pair for _, group in selected for pair in group])
    if plan.mode == "elapsed":

        def last(name):
            matches = named(name)
            if not matches or not matches[-1][0]["day"]:
                return None
            return max(
                ((v, r) for v, r in matches if v["day"]),
                key=lambda pair: pair[0]["day"],
                default=None,
            )

        first = last(plan.name)
        second = last(plan.until) if plan.until else None
        if not first or (
            plan.until and (not second or first[1]["id"] == second[1]["id"])
        ):
            return None
        start = date.fromisoformat(first[0]["day"])
        end = (
            date.fromisoformat(second[0]["day"])
            if second
            else (day(as_of) if as_of is not None else datetime.now(UTC).date())
        )
        days = abs((end - start).days)
        weeks, extra = divmod(days, 7)
        duration = f"{days} days"
        if plan.unit == "weeks":
            duration = (
                f"{weeks} weeks and {extra} day{'s' if extra != 1 else ''} ({duration})"
            )
        return result(
            f"{first[0]['name']} on {start} to {second[0]['name'] if second else 'question date'} on {end}: {duration}.",
            [first] + ([second] if second else []),
        )
    return None
