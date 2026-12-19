"""Compile customer YAML into data validators. No customer SQL or executable tags."""

import hashlib
import json
import math
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from yaml.constructor import ConstructorError


class Invalid(ValueError):
    pass


class Conflict(Exception):
    pass


class NotReady(Exception):
    pass


class Loader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        result = super().construct_mapping(node, deep)
        if len(result) != len(node.value):
            raise ConstructorError(None, None, "duplicate field", node.start_mark)
        return result


def digest(value):
    return hashlib.sha256(
        json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    ).hexdigest()


SCALAR = {
    "string": (str,),
    "integer": (int,),
    "number": (float, int),
    "boolean": (bool,),
}


class Closed(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Entity(Closed):
    key: list[str] = Field(min_length=1, max_length=1)
    properties: dict[str, Literal["string", "integer", "number", "boolean"]]
    description: str = ""


class Relation(Closed):
    model_config = ConfigDict(extra="forbid", strict=True, serialize_by_alias=True)
    source: str = Field(alias="from")
    to: str
    description: str = ""
    temporal: bool = True
    qualifiers: dict[str, str] = Field(default_factory=dict)
    cardinality: Literal["one_per_scope"] = "one_per_scope"


class Ontology(Closed):
    specVersion: Literal["blackbox.ontology.v1"] = "blackbox.ontology.v1"
    name: str = Field(min_length=1, max_length=128)
    version: str = Field(min_length=1, max_length=80)
    entities: dict[str, Entity] = Field(min_length=1)
    relations: dict[str, Relation] = Field(min_length=1)

    @model_validator(mode="after")
    def endpoints(self):
        for name, kind in self.entities.items():
            if name in SCALAR or kind.properties.get(kind.key[0]) != "string":
                raise ValueError("entity needs a single string identity")
        if len({r.source for r in self.relations.values()}) != 1:
            raise ValueError("all relations must share one actor type")
        for name, r in self.relations.items():
            if (
                not name.isidentifier()
                or r.source not in self.entities
                or (r.to not in self.entities and r.to not in SCALAR)
            ):
                raise ValueError("invalid predicate name or endpoint")
            if r.qualifiers not in ({}, {"task_id": "string"}):
                raise ValueError("only task_id is a supported qualifier")
        return self


def validate_profile(data):
    if isinstance(data, dict) and data.get("specVersion") == "blackbox.ontology.v2":
        from .rdf import Profile

        return Profile.model_validate(data).model_dump(exclude_none=True)
    return Ontology.model_validate(data).model_dump(by_alias=True)


def load_ontology(text):
    try:
        return validate_profile(yaml.load(text, Loader=Loader))
    except (yaml.YAMLError, ValidationError, RecursionError) as exc:
        raise Invalid(f"invalid ontology: {exc}") from exc


def validate_changes(ontology, changes):
    if not isinstance(changes, list):
        raise Invalid("expected a list of operations")
    seen = set()
    for change in changes:
        if not isinstance(change, dict):
            raise Invalid("invalid operation")
        pred = change.get("predicate")
        if (
            not isinstance(pred, str)
            or pred not in ontology["relations"]
            or pred in seen
        ):
            raise Invalid("unknown or duplicate predicate")
        seen.add(pred)
        if change.get("op") == "withdraw" and set(change) == {"op", "predicate"}:
            continue
        if change.get("op") != "set" or set(change) != {"op", "predicate", "value"}:
            raise Invalid("expected set with value or withdraw")
        v = change["value"]
        target = ontology["relations"][pred]["to"]
        if (
            type(v) not in SCALAR.get(target, (str,))
            or isinstance(v, float)
            and not math.isfinite(v)
            or isinstance(v, str)
            and not v.strip()
        ):
            raise Invalid(f"incorrect value type for {pred}")
