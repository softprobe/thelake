"""Trusted declarations for RDF resources described by a Claim."""

import re
from typing import Literal

from pydantic import Field, model_validator

from .ontology import Closed

Operations = Literal["latest", "compare", "count", "total", "elapsed"]
RESERVED = {
    "https://schema.org/author",
    "https://schema.org/text",
    "https://schema.org/about",
    "https://schema.org/eventSchedule",
    "https://schema.org/startDate",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
    "http://www.w3.org/2006/time#hasTime",
}


class Example(Closed):
    text: str = Field(min_length=1, max_length=512)
    accept: bool


class Concept(Closed):
    type: str
    role: str
    label: str = "https://schema.org/name"
    target: str | None = None
    fields: dict[str, str] = Field(default_factory=dict, max_length=16)
    time: Literal["date", "instant"] = "date"
    periodic: bool = False
    currency: str | None = Field(default=None, pattern=r"^(?:[A-Z]{3}|\$)$")
    identifier_prefix: str | None = Field(default=None, min_length=1, max_length=32)
    identity: Literal["name", "name_day"] = "name_day"
    queries: list[Operations] = Field(default_factory=list, max_length=5)
    require: list[str] = Field(default_factory=list, max_length=64)
    exclude: list[str] = Field(default_factory=list, max_length=64)
    guidance: str = Field(default="", max_length=2048)
    examples: list[Example] = Field(default_factory=list, max_length=12)
    strip_prefix: list[str] = Field(default_factory=list, max_length=16)
    strip_suffix: list[str] = Field(default_factory=list, max_length=16)
    aliases: dict[str, str] = Field(default_factory=dict, max_length=128)

    @model_validator(mode="after")
    def valid(self):
        predicates = [self.role, self.label, *self.fields.values()]
        if len(set(predicates)) != len(predicates) or RESERVED.intersection(predicates):
            raise ValueError("reserved or repeated predicate")
        for value in [*predicates, self.type, self.target]:
            if value is not None and not re.fullmatch(
                r'(?:https?://|urn:)[^\s<>"{}|\\^\x60]+', value
            ):
                raise ValueError("absolute RDF IRI required")
        if any(
            not key.isidentifier()
            or key.startswith(("_", "model_"))
            or hasattr(Closed, key)
            or key
            in {
                "name",
                "who",
                "kind",
                "day",
                "fields",
                "amount",
                "frequency",
                "generated",
                "when",
                "quote",
                "currency",
                "lower",
            }
            for key in self.fields
        ):
            raise ValueError("invalid or reserved field")
        if self.identifier_prefix and self.identity != "name":
            raise ValueError("identifier prefix requires name identity")
        if "total" in self.queries and not self.currency:
            raise ValueError("totals require a currency")
        if self.periodic and self.currency:
            raise ValueError("use separate resources for a schedule and an amount")
        phrases = (
            self.require
            + self.exclude
            + self.strip_prefix
            + self.strip_suffix
            + list(self.aliases)
            + list(self.aliases.values())
        )
        if any(not term.strip() or len(term) > 128 for term in phrases):
            raise ValueError("expected nonempty phrases")
        return self
