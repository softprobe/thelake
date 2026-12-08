#!/usr/bin/env python3
"""Session-storage and promoted-column benchmark for thelake.

Measures full-payload OTLP ingest, session reconstruction by session_id,
Parquet compression on disk, and alternating A/B queries comparing promoted
columns against MAP attribute lookups.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import random
import statistics
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

_PERF_DIR = Path(__file__).absolute().parent
_SQL_DIR = _PERF_DIR / "sql"
if str(_PERF_DIR) not in sys.path:
    sys.path.insert(0, str(_PERF_DIR))


def load_sql(name: str, **params: str) -> str:
    template = (_SQL_DIR / name).read_text(encoding="utf-8").strip()
    return template.format(**params) if params else template

from percentiles import summarize  # noqa: E402
from process_cpu import read_jiffies, cpu_ratio  # noqa: E402

PROMOTION_MANIFEST = """specVersion: softprobe.promotion.v1
target:
  kind: telemetry_columns
  tables: [traces]
columns:
  - name: observation_type
    type: string
    nullable: true
    source:
      from: attribute
      key: sp.observation.type
  - name: model_name
    type: string
    nullable: true
    source:
      from: attribute
      key: gen_ai.request.model
  - name: model_provider
    type: string
    nullable: true
    source:
      from: attribute
      key: gen_ai.provider.name
  - name: user_id
    type: string
    nullable: true
    source:
      from: attribute
      key: sp.user.id
  - name: workflow
    type: string
    nullable: true
    source:
      from: attribute
      key: sp.workflow
  - name: input_tokens
    type: int64
    nullable: true
    source:
      from: attribute
      key: gen_ai.usage.input_tokens
  - name: output_tokens
    type: int64
    nullable: true
    source:
      from: attribute
      key: gen_ai.usage.output_tokens
  - name: total_tokens
    type: int64
    nullable: true
    source:
      from: attribute
      key: gen_ai.usage.total_tokens
  - name: total_cost
    type: double
    nullable: true
    source:
      from: attribute
      key: sp.cost.total
  - name: session_attr_id
    type: string
    nullable: true
    source:
      from: attribute
      key: sp.session.id
  - name: service_name
    type: string
    nullable: true
    source:
      from: resource_attribute
      key: service.name
"""


@dataclass(frozen=True)
class PayloadProfile:
    name: str
    traces_per_session: int
    spans_per_trace: int
    request_body_bytes: int
    response_body_bytes: int


PROFILES: dict[str, PayloadProfile] = {
    "small_chat": PayloadProfile("small_chat", traces_per_session=2, spans_per_trace=5, request_body_bytes=1024, response_body_bytes=3072),
    "agent_16k": PayloadProfile("agent_16k", traces_per_session=20, spans_per_trace=8, request_body_bytes=4096, response_body_bytes=12288),
    "tool_agent": PayloadProfile("tool_agent", traces_per_session=4, spans_per_trace=8, request_body_bytes=8192, response_body_bytes=24576),
}


@dataclass(frozen=True)
class SessionManifest:
    session_id: str
    user_id: str
    workflow: str
    expected_spans: int
    expected_body_bytes: int


def mint_assertion(workspace_id: str, secret: str, ttl_seconds: int = 3600) -> str:
    def b64(raw: bytes) -> str:
        return base64.urlsafe_b64encode(raw).decode().rstrip("=")

    header = b64(b'{"alg":"HS256","typ":"JWT"}')
    payload = {
        "iss": "softprobe-edge",
        "aud": "sp-backend",
        "sub": "bench-session-storage",
        "workspace_id": workspace_id,
        "roles": ["member"],
        "exp": int(time.time()) + ttl_seconds,
    }
    payload_b64 = b64(json.dumps(payload, separators=(",", ":")).encode())
    signing = f"{header}.{payload_b64}"
    sig = hmac.new(secret.encode(), signing.encode(), hashlib.sha256).digest()
    return f"{signing}.{b64(sig)}"


_REALISTIC_USERS = (
    "alice.chen@acme.io",
    "marcus.diaz@northstar.dev",
    "priya.nair@cloudops.co",
    "jonah.klein@finledger.ai",
    "sofia.rossi@voyagehq.com",
    "devon.brooks@retailgrid.net",
)
_REALISTIC_CITIES = (
    ("SFO", "San Francisco"),
    ("JFK", "New York"),
    ("LHR", "London"),
    ("NRT", "Tokyo"),
    ("SIN", "Singapore"),
    ("FRA", "Frankfurt"),
    ("SEA", "Seattle"),
    ("ORD", "Chicago"),
)
_REALISTIC_CARRIERS = ("UA", "DL", "BA", "ANA", "SQ", "LH", "AA", "AF")
_REALISTIC_WORDS = (
    "account", "action", "adapter", "agent", "airline", "alert", "amount", "analysis",
    "anomaly", "approval", "arrival", "artifact", "assertion", "audit", "auth", "availability",
    "backend", "baggage", "balance", "batch", "billing", "booking", "branch", "budget",
    "cabin", "cache", "calendar", "callback", "campaign", "cancel", "capacity", "carrier",
    "catalog", "category", "change", "channel", "charge", "check", "checkout", "city",
    "claim", "clause", "client", "cluster", "column", "commit", "compare", "compliance",
    "confirm", "connect", "context", "contract", "control", "convert", "corporate", "cost",
    "country", "coupon", "credit", "currency", "customer", "dataset", "deadline", "debug",
    "decision", "default", "delay", "delivery", "depart", "deploy", "detail", "device",
    "diagnose", "diff", "discount", "dispatch", "document", "domain", "draft", "duration",
    "economy", "edition", "egress", "eligible", "email", "encode", "endpoint", "engine",
    "entity", "entry", "error", "escalate", "estimate", "evaluate", "event", "evidence",
    "exchange", "execute", "expand", "expense", "clarify", "export", "extract", "failure",
    "fallback", "fare", "feature", "feedback", "field", "filter", "finance", "flight",
    "flush", "forecast", "format", "forward", "gateway", "generate", "global", "graph",
    "guardrail", "handler", "header", "health", "history", "hotel", "identity", "impact",
    "import", "inbound", "incident", "index", "ingest", "input", "inspect", "instance",
    "intent", "invoice", "issue", "item", "itinerary", "journal", "kernel", "latency",
    "layout", "ledger", "legacy", "limit", "lineage", "listing", "loader", "locale",
    "location", "lookup", "loyalty", "manifest", "margin", "market", "match", "matrix",
    "member", "memory", "merchant", "message", "metadata", "method", "metric", "migrate",
    "model", "monitor", "network", "notice", "number", "object", "offer", "offset",
    "option", "order", "origin", "outcome", "output", "override", "package", "packet",
    "page", "partner", "passenger", "patch", "path", "pattern", "payload", "payment",
    "pending", "percent", "period", "permit", "pipeline", "plan", "platform", "policy",
    "portal", "prefix", "premium", "preview", "price", "primary", "priority", "privacy",
    "process", "product", "profile", "project", "promote", "prompt", "protocol", "provider",
    "publish", "purchase", "query", "queue", "quota", "ranking", "rating", "reader",
    "reason", "receipt", "record", "recover", "reduce", "refund", "region", "register",
    "release", "reload", "remark", "remote", "renewal", "repair", "replay", "report",
    "request", "require", "reserve", "resolve", "resource", "response", "restore", "result",
    "retail", "retain", "retry", "return", "revenue", "review", "revision", "reward",
    "route", "routing", "runtime", "sample", "sandbox", "schedule", "schema", "score",
    "search", "season", "seat", "section", "segment", "select", "sender", "sequence",
    "server", "service", "session", "settle", "shard", "shipping", "signal", "snapshot",
    "source", "span", "stage", "standard", "status", "storage", "stream", "summary",
    "support", "surface", "symbol", "sync", "system", "table", "target", "tariff",
    "tenant", "terminal", "thread", "ticket", "tier", "timeout", "token", "tool",
    "trace", "traffic", "transfer", "transit", "travel", "trigger", "upgrade", "upload",
    "upstream", "usage", "user", "validate", "value", "variant", "vendor", "verify",
    "version", "voucher", "waiver", "wallet", "warning", "webhook", "window", "worker",
    "workflow", "workspace", "writer",
)


def _realistic_sentence(rng: random.Random, word_count: int) -> str:
    words = rng.choices(_REALISTIC_WORDS, k=word_count)
    words[0] = words[0].capitalize()
    return " ".join(words) + "."


def _realistic_turn_message(rng: random.Random, idx: int, seed: str) -> dict[str, Any]:
    origin_code, origin_name = rng.choice(_REALISTIC_CITIES)
    dest_code, dest_name = rng.choice(_REALISTIC_CITIES)
    carrier = rng.choice(_REALISTIC_CARRIERS)
    flight_no = rng.randint(100, 999)
    fare_usd = round(rng.uniform(185.0, 2490.0), 2)
    booking_ref = f"{carrier}{rng.randint(100000, 999999)}"
    user = rng.choice(_REALISTIC_USERS)
    role_name = ("user", "assistant", "tool")[idx % 3]
    if role_name == "tool":
        return {
            "role": "tool",
            "tool_call_id": f"call_{rng.getrandbits(48):012x}",
            "name": "search_itineraries",
            "content": json.dumps(
                {
                    "booking_ref": booking_ref,
                    "passenger": user,
                    "route": f"{origin_code}->{dest_code}",
                    "departure_city": origin_name,
                    "arrival_city": dest_name,
                    "flight": f"{carrier}{flight_no}",
                    "fare_usd": fare_usd,
                    "cabin": rng.choice(("economy", "premium_economy", "business")),
                    "refundable": bool(rng.getrandbits(1)),
                    "seats_left": rng.randint(1, 9),
                    "notes": _realistic_sentence(rng, 18),
                    "trace_hint": f"{seed}-{idx}",
                },
                separators=(",", ":"),
            ),
        }
    return {
        "role": role_name,
        "content": (
            f"Turn {idx} ({booking_ref}, {origin_code}->{dest_code}, ${fare_usd:.2f}): "
            f"{_realistic_sentence(rng, 22)} {_realistic_sentence(rng, 18)}"
        ),
    }


def _realistic_result_item(rng: random.Random, idx: int, seed: str) -> dict[str, Any]:
    origin_code, origin_name = rng.choice(_REALISTIC_CITIES)
    dest_code, dest_name = rng.choice(_REALISTIC_CITIES)
    carrier = rng.choice(_REALISTIC_CARRIERS)
    flight_no = rng.randint(100, 999)
    fare_usd = round(rng.uniform(185.0, 2490.0), 2)
    duration_min = rng.randint(95, 840)
    return {
        "option_id": f"opt_{idx}_{rng.getrandbits(32):08x}",
        "carrier": carrier,
        "flight_number": f"{carrier}{flight_no}",
        "origin": {"code": origin_code, "city": origin_name},
        "destination": {"code": dest_code, "city": dest_name},
        "duration_minutes": duration_min,
        "fare_usd": fare_usd,
        "fare_class": rng.choice(("Y", "B", "M", "W", "J", "C")),
        "policy_compliant": bool(rng.getrandbits(1)),
        "notes": f"{_realistic_sentence(rng, 20)} (ref {seed}-{idx})",
    }


def _make_json_body(target_bytes: int, seed: str, role: str, entropy: str = "realistic") -> str:
    if entropy == "repetitive":
        prefix = json.dumps({"role": role, "seed": seed, "payload": ""})
        pad_len = max(0, target_bytes - len(prefix))
        chunk = f"{seed}:{role}:prompt_turn_context_and_tool_output_"
        reps = (pad_len // len(chunk)) + 1
        text = (chunk * reps)[:pad_len]
        return json.dumps({"role": role, "seed": seed, "payload": text})

    rng = random.Random(f"{seed}:{role}")
    if role == "request":
        doc: dict[str, Any] = {
            "model": rng.choice(("gpt-4o", "claude-3-7-sonnet", "gemini-2.5-pro")),
            "temperature": 0.2,
            "max_tokens": 1024,
            "metadata": {
                "request_id": f"req_{rng.getrandbits(48):012x}",
                "seed": seed,
                "user": rng.choice(_REALISTIC_USERS),
            },
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "You are a production travel and operations assistant. Verify policy compliance, "
                        "cite exact booking references, and call structured tools before confirming changes."
                    ),
                }
            ],
        }
        items = doc["messages"]
        builder = _realistic_turn_message
    else:
        prompt_tokens = rng.randint(600, 1800)
        completion_tokens = rng.randint(400, 2200)
        doc = {
            "id": f"chatcmpl_{rng.getrandbits(48):012x}",
            "object": "chat.completion",
            "model": rng.choice(("gpt-4o", "claude-3-7-sonnet", "gemini-2.5-pro")),
            "seed": seed,
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            },
            "summary": _realistic_sentence(rng, 20),
            "results": [],
        }
        items = doc["results"]
        builder = _realistic_result_item

    encoded = json.dumps(doc, separators=(",", ":"))
    idx = 0
    while len(encoded) < target_bytes:
        items.append(builder(rng, idx, seed))
        idx += 1
        encoded = json.dumps(doc, separators=(",", ":"))
    return encoded


def build_payload_session(
    *,
    profile: PayloadProfile,
    session_idx: int,
    user_id: str,
    workflow: str,
    now_ns: int,
    entropy: str = "realistic",
) -> tuple[dict[str, Any], SessionManifest]:
    session_id = f"bench-{profile.name}-{session_idx:06d}-{uuid.uuid4().hex[:8]}"
    spans: list[dict[str, Any]] = []
    total_body_bytes = 0

    for t in range(profile.traces_per_session):
        trace_id = os.urandom(16).hex()
        root_id = os.urandom(8).hex()
        base_ns = now_ns - (profile.traces_per_session - t) * 1_000_000_000

        for s in range(profile.spans_per_trace):
            span_id = root_id if s == 0 else os.urandom(8).hex()
            parent_id = "" if s == 0 else root_id
            req_body = _make_json_body(profile.request_body_bytes, f"{session_id}-{t}-{s}", "request", entropy=entropy)
            resp_body = _make_json_body(profile.response_body_bytes, f"{session_id}-{t}-{s}", "response", entropy=entropy)
            total_body_bytes += len(req_body) + len(resp_body)

            attrs = [
                {"key": "sp.session.id", "value": {"stringValue": session_id}},
                {"key": "sp.user.id", "value": {"stringValue": user_id}},
                {"key": "sp.workflow", "value": {"stringValue": workflow}},
                {"key": "sp.observation.type", "value": {"stringValue": "agent" if s == 0 else "generation"}},
                {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-4o"}},
                {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "500"}},
                {"key": "gen_ai.usage.output_tokens", "value": {"intValue": "250"}},
                {"key": "http.request.method", "value": {"stringValue": "POST"}},
                {"key": "http.request.path", "value": {"stringValue": "/v1/chat/completions"}},
                {"key": "http.response.status_code", "value": {"intValue": "200"}},
                {"key": "http.request.body", "value": {"stringValue": req_body}},
                {"key": "http.response.body", "value": {"stringValue": resp_body}},
            ]
            spans.append(
                {
                    "traceId": trace_id,
                    "spanId": span_id,
                    "parentSpanId": parent_id,
                    "name": "agent.turn" if s == 0 else f"llm.call.{s}",
                    "kind": 1,
                    "startTimeUnixNano": str(base_ns + s * 20_000_000),
                    "endTimeUnixNano": str(base_ns + (s + 1) * 20_000_000),
                    "attributes": attrs,
                    "status": {"code": 1, "message": ""},
                }
            )

    body = {
        "resourceSpans": [
            {
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "bench-agent"}}]},
                "scopeSpans": [{"scope": {"name": "bench.session"}, "spans": spans}],
            }
        ]
    }
    manifest = SessionManifest(
        session_id=session_id,
        user_id=user_id,
        workflow=workflow,
        expected_spans=len(spans),
        expected_body_bytes=total_body_bytes,
    )
    return body, manifest


def provision_workspace(
    *,
    base_url: str,
    admin_key: str,
    assertion_secret: str,
    data_root: str,
    tag: str,
) -> tuple[str, str, str]:
    ws_id = str(uuid.uuid4())
    schema = f"bench_{tag}_{ws_id.replace('-', '')[:16]}"
    if data_root.startswith("gs://") or data_root.startswith("s3://"):
        data_path = f"{data_root.rstrip('/')}/{schema}"
    else:
        local_path = Path(data_root) / schema
        local_path.mkdir(parents=True, exist_ok=True)
        data_path = str(local_path)
    r = requests.post(
        f"{base_url}/v1/workspaces",
        headers={"Authorization": f"Bearer {admin_key}", "Content-Type": "application/json"},
        json={
            "workspaceId": ws_id,
            "storageHints": {
                "ducklakeMetadataSchema": schema,
                "ducklakeDataPath": data_path,
            },
        },
        timeout=30,
    )
    r.raise_for_status()
    token = mint_assertion(ws_id, assertion_secret)
    return ws_id, token, data_path


def apply_promotion(base_url: str, token: str) -> None:
    r = requests.post(
        f"{base_url}/v1/promotions/apply",
        headers={"X-Softprobe-Assertion": token, "Content-Type": "application/json"},
        json={"manifestYaml": PROMOTION_MANIFEST},
        timeout=30,
    )
    r.raise_for_status()


def dir_bytes(data_path: str) -> int:
    if data_path.startswith("gs://"):
        import shutil
        import subprocess
        if shutil.which("gcloud") is None:
            return 0
        out = subprocess.run(
            ["gcloud", "storage", "du", "-s", data_path],
            capture_output=True,
            text=True,
            check=False,
        )
        if out.returncode == 0 and out.stdout.strip():
            try:
                return int(out.stdout.strip().split()[0])
            except ValueError:
                return 0
        return 0
    path = Path(data_path)
    if not path.exists():
        return 0
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def batch_payload_sessions(
    sessions: list[tuple[dict[str, Any], SessionManifest]],
    batch_sessions: int,
) -> list[tuple[dict[str, Any], int, int]]:
    """Group session OTLP payloads into collector-style batches.

    Returns (otlp_body, span_count, body_bytes) per HTTP POST.
    """
    if batch_sessions <= 1:
        return [
            (body, m.expected_spans, m.expected_body_bytes)
            for body, m in sessions
        ]
    batches: list[tuple[dict[str, Any], int, int]] = []
    for i in range(0, len(sessions), batch_sessions):
        chunk = sessions[i : i + batch_sessions]
        merged_spans: list[dict[str, Any]] = []
        span_count = 0
        body_bytes = 0
        for body, m in chunk:
            for rs in body.get("resourceSpans", []):
                for ss in rs.get("scopeSpans", []):
                    merged_spans.extend(ss.get("spans", []))
            span_count += m.expected_spans
            body_bytes += m.expected_body_bytes
        merged_body = {
            "resourceSpans": [
                {
                    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "bench-agent"}}]},
                    "scopeSpans": [{"scope": {"name": "bench.session"}, "spans": merged_spans}],
                }
            ]
        }
        batches.append((merged_body, span_count, body_bytes))
    return batches


def wait_until_session_readable(
    *,
    read_url: str,
    token: str,
    manifest: SessionManifest,
    timeout_s: float = 120.0,
) -> float:
    """Poll read_url until the final ingested session is completely readable."""
    t0 = time.perf_counter()
    deadline = t0 + timeout_s
    while time.perf_counter() < deadline:
        try:
            r = requests.get(
                f"{read_url}/v1/sessions/{manifest.session_id}",
                headers={"X-Softprobe-Assertion": token, "Connection": "close"},
                timeout=15,
            )
            if r.status_code == 200:
                spans = r.json().get("spans", [])
                body_len = 0
                for sp in spans:
                    attrs = sp.get("attributes") or {}
                    req = sp.get("httpRequestBody") or sp.get("http_request_body") or attrs.get("http.request.body") or ""
                    resp = sp.get("httpResponseBody") or sp.get("http_response_body") or attrs.get("http.response.body") or ""
                    body_len += len(req) + len(resp)
                if len(spans) == manifest.expected_spans and body_len == manifest.expected_body_bytes:
                    return time.perf_counter() - t0
        except (requests.RequestException, ValueError):
            pass
        time.sleep(0.25)
    raise TimeoutError(f"session {manifest.session_id} not readable within {timeout_s}s")


def _otlp_any_value(val: dict[str, Any]):
    from opentelemetry.proto.common.v1.common_pb2 import AnyValue, ArrayValue, KeyValue, KeyValueList

    if "stringValue" in val:
        return AnyValue(string_value=str(val["stringValue"]))
    if "intValue" in val:
        return AnyValue(int_value=int(val["intValue"]))
    if "doubleValue" in val:
        return AnyValue(double_value=float(val["doubleValue"]))
    if "boolValue" in val:
        return AnyValue(bool_value=bool(val["boolValue"]))
    if "bytesValue" in val:
        raw = val["bytesValue"]
        b = raw if isinstance(raw, (bytes, bytearray)) else base64.b64decode(raw)
        return AnyValue(bytes_value=bytes(b))
    if "arrayValue" in val:
        return AnyValue(
            array_value=ArrayValue(
                values=[_otlp_any_value(v) for v in val["arrayValue"].get("values", [])]
            )
        )
    if "kvlistValue" in val:
        return AnyValue(
            kvlist_value=KeyValueList(
                values=[
                    KeyValue(key=kv["key"], value=_otlp_any_value(kv.get("value", {})))
                    for kv in val["kvlistValue"].get("values", [])
                ]
            )
        )
    return AnyValue()


def encode_otlp_payload(body: dict[str, Any], payload_format: str) -> tuple[bytes, str]:
    if payload_format == "json":
        return json.dumps(body, separators=(",", ":")).encode(), "application/json"

    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
    from opentelemetry.proto.common.v1.common_pb2 import InstrumentationScope, KeyValue
    from opentelemetry.proto.resource.v1.resource_pb2 import Resource
    from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span, Status

    resource_spans = []
    for rs in body.get("resourceSpans", []):
        res_attrs = [
            KeyValue(key=kv["key"], value=_otlp_any_value(kv.get("value", {})))
            for kv in rs.get("resource", {}).get("attributes", [])
        ]
        scope_spans = []
        for ss in rs.get("scopeSpans", []):
            scope_dict = ss.get("scope", {})
            scope = InstrumentationScope(name=scope_dict.get("name", ""))
            spans = []
            for sp in ss.get("spans", []):
                st = sp.get("status") or {}
                spans.append(
                    Span(
                        trace_id=bytes.fromhex(sp["traceId"]) if sp.get("traceId") else b"",
                        span_id=bytes.fromhex(sp["spanId"]) if sp.get("spanId") else b"",
                        parent_span_id=bytes.fromhex(sp["parentSpanId"]) if sp.get("parentSpanId") else b"",
                        name=sp.get("name", ""),
                        kind=int(sp.get("kind", 0)),
                        start_time_unix_nano=int(sp.get("startTimeUnixNano", 0)),
                        end_time_unix_nano=int(sp.get("endTimeUnixNano", 0)),
                        attributes=[
                            KeyValue(key=kv["key"], value=_otlp_any_value(kv.get("value", {})))
                            for kv in sp.get("attributes", [])
                        ],
                        status=Status(code=int(st.get("code", 0)), message=str(st.get("message", ""))),
                    )
                )
            scope_spans.append(ScopeSpans(scope=scope, spans=spans))
        resource_spans.append(ResourceSpans(resource=Resource(attributes=res_attrs), scope_spans=scope_spans))
    return ExportTraceServiceRequest(resource_spans=resource_spans).SerializeToString(), "application/x-protobuf"


def ingest_sessions(
    *,
    base_url: str,
    token: str,
    sessions: list[tuple[dict[str, Any], SessionManifest]],
    concurrency: int,
    pid: int | None,
    batch_sessions: int = 1,
    no_keepalive: bool = False,
    read_url_for_drain: str | None = None,
    payload_format: str = "protobuf",
) -> dict[str, Any]:
    latencies: list[float] = []
    errors = 0
    raw_json_bytes = 0
    total_spans = 0
    total_body_bytes = 0
    lock = threading.Lock()
    local = threading.local()
    batches = batch_payload_sessions(sessions, batch_sessions)
    # Pre-encode payloads before timing so client serialization does not cap ingest.
    content_type = "application/x-protobuf" if payload_format == "protobuf" else "application/json"
    encoded_batches = [
        (encode_otlp_payload(body, payload_format)[0], span_count, body_bytes)
        for body, span_count, body_bytes in batches
    ]

    def get_sess() -> requests.Session:
        if not hasattr(local, "s"):
            local.s = requests.Session()
        return local.s

    def send_one(item: tuple[bytes, int, int]) -> None:
        nonlocal errors, raw_json_bytes, total_spans, total_body_bytes
        encoded, span_count, body_bytes = item
        t0 = time.perf_counter()
        ok = False
        try:
            headers = {"X-Softprobe-Assertion": token, "Content-Type": content_type}
            if no_keepalive:
                headers["Connection"] = "close"
            r = get_sess().post(
                f"{base_url}/v1/traces",
                headers=headers,
                data=encoded,
                timeout=120,
            )
            ok = r.status_code < 300
        except requests.RequestException:
            ok = False
        ms = (time.perf_counter() - t0) * 1000
        with lock:
            latencies.append(ms)
            if ok:
                raw_json_bytes += len(encoded)
                total_spans += span_count
                total_body_bytes += body_bytes
            else:
                errors += 1

    driver_pid = os.getpid()
    dj0 = read_jiffies(driver_pid)
    j0 = read_jiffies(pid) if pid else None
    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        futs = [ex.submit(send_one, item) for item in encoded_batches]
        for f in as_completed(futs):
            f.result()
    wall_s = time.perf_counter() - t_start
    j1 = read_jiffies(pid) if pid else None
    dj1 = read_jiffies(driver_pid)
    cpu_cores = cpu_ratio(j0, j1, wall_s) if (j0 is not None and j1 is not None) else None
    driver_cpu_cores = cpu_ratio(dj0, dj1, wall_s) if (dj0 is not None and dj1 is not None) else None

    drain_s = 0.0
    if read_url_for_drain and sessions and errors == 0:
        drain_s = wait_until_session_readable(
            read_url=read_url_for_drain,
            token=token,
            manifest=sessions[-1][1],
        )
    durable_wall_s = wall_s + drain_s
    raw_mb = raw_json_bytes / (1024 * 1024)

    return {
        "wall_s": round(wall_s, 3),
        "drain_s": round(drain_s, 3),
        "durable_wall_s": round(durable_wall_s, 3),
        "batches": len(encoded_batches),
        "batch_sessions": batch_sessions,
        "errors": errors,
        "batches_ok": len(encoded_batches) - errors,
        "spans": total_spans,
        "raw_json_mb": round(raw_mb, 3),
        "body_mb": round(total_body_bytes / (1024 * 1024), 3),
        "throughput_mb_s": round(raw_mb / max(wall_s, 1e-6), 3),
        "durable_throughput_mb_s": round(raw_mb / max(durable_wall_s, 1e-6), 3),
        "spans_per_s": round(total_spans / max(wall_s, 1e-6), 1),
        "durable_spans_per_s": round(total_spans / max(durable_wall_s, 1e-6), 1),
        "cpu_cores": round(cpu_cores, 3) if cpu_cores is not None else None,
        "driver_cpu_cores": round(driver_cpu_cores, 3) if driver_cpu_cores is not None else None,
        **summarize(latencies),
    }


def rebuild_summary(base_url: str, token: str, from_ts: str, to_ts: str) -> float | None:
    t0 = time.perf_counter()
    r = requests.post(
        f"{base_url}/v1/sessions/summary/rebuild",
        headers={"X-Softprobe-Assertion": token, "Content-Type": "application/json"},
        json={"from": from_ts, "to": to_ts},
        timeout=120,
    )
    if r.status_code == 409:
        return None
    r.raise_for_status()
    return round((time.perf_counter() - t0) * 1000, 2)


def bench_read_by_session(
    *,
    base_url: str,
    token: str,
    manifests: list[SessionManifest],
    concurrency: int,
    pid: int | None,
    no_keepalive: bool = False,
) -> dict[str, Any]:
    latencies: list[float] = []
    errors = 0
    completeness_failures = 0
    resp_bytes = 0
    lock = threading.Lock()
    local = threading.local()

    def get_sess() -> requests.Session:
        if not hasattr(local, "s"):
            local.s = requests.Session()
        return local.s

    def read_one(m: SessionManifest) -> None:
        nonlocal errors, completeness_failures, resp_bytes
        t0 = time.perf_counter()
        ok = False
        complete = False
        nbytes = 0
        try:
            headers = {"X-Softprobe-Assertion": token}
            if no_keepalive:
                headers["Connection"] = "close"
            r = get_sess().get(
                f"{base_url}/v1/sessions/{m.session_id}",
                headers=headers,
                timeout=60,
            )
            nbytes = len(r.content)
            if r.status_code == 200:
                ok = True
                data = r.json()
                spans = data.get("spans", [])
                body_len = 0
                for sp in spans:
                    attrs = sp.get("attributes") or {}
                    req = sp.get("httpRequestBody") or sp.get("http_request_body") or attrs.get("http.request.body") or ""
                    resp = sp.get("httpResponseBody") or sp.get("http_response_body") or attrs.get("http.response.body") or ""
                    body_len += len(req) + len(resp)
                complete = len(spans) == m.expected_spans and body_len == m.expected_body_bytes
        except (requests.RequestException, ValueError):
            ok = False
        ms = (time.perf_counter() - t0) * 1000
        with lock:
            latencies.append(ms)
            resp_bytes += nbytes
            if not ok:
                errors += 1
            elif not complete:
                completeness_failures += 1

    driver_pid = os.getpid()
    dj0 = read_jiffies(driver_pid)
    j0 = read_jiffies(pid) if pid else None
    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        futs = [ex.submit(read_one, m) for m in manifests]
        for f in as_completed(futs):
            f.result()
    wall_s = time.perf_counter() - t_start
    j1 = read_jiffies(pid) if pid else None
    dj1 = read_jiffies(driver_pid)
    cpu_cores = cpu_ratio(j0, j1, wall_s) if (j0 is not None and j1 is not None) else None
    driver_cpu_cores = cpu_ratio(dj0, dj1, wall_s) if (dj0 is not None and dj1 is not None) else None

    return {
        "wall_s": round(wall_s, 3),
        "errors": errors,
        "completeness_failures": completeness_failures,
        "read_mb": round(resp_bytes / (1024 * 1024), 3),
        "throughput_mb_s": round((resp_bytes / (1024 * 1024)) / max(wall_s, 1e-6), 3),
        "qps": round(len(manifests) / max(wall_s, 1e-6), 2),
        "cpu_cores": round(cpu_cores, 3) if cpu_cores is not None else None,
        "driver_cpu_cores": round(driver_cpu_cores, 3) if driver_cpu_cores is not None else None,
        **summarize(latencies),
    }


def run_sql(base_url: str, token: str, sql: str) -> tuple[float, int, bool]:
    t0 = time.perf_counter()
    try:
        r = requests.post(
            f"{base_url}/v1/query/sql",
            headers={"X-Softprobe-Assertion": token, "Content-Type": "application/json"},
            json={"sql": sql},
            timeout=60,
        )
    except requests.RequestException:
        return (time.perf_counter() - t0) * 1000, 0, False
    ms = (time.perf_counter() - t0) * 1000
    if r.status_code != 200:
        return ms, 0, False
    data = r.json()
    return ms, int(data.get("row_count", 0)), True


def bench_promoted_vs_variant(
    *,
    base_url: str,
    promoted_token: str,
    variant_token: str,
    target_user: str,
    from_ts: str,
    to_ts: str,
    trials: int,
) -> dict[str, Any]:
    point_promoted_sql = load_sql("point_promoted.sql", from_ts=from_ts, to_ts=to_ts, target_user=target_user)
    point_variant_sql = load_sql("point_variant.sql", from_ts=from_ts, to_ts=to_ts, target_user=target_user)
    agg_promoted_sql = load_sql("agg_promoted.sql", from_ts=from_ts, to_ts=to_ts)
    agg_variant_sql = load_sql("agg_variant.sql", from_ts=from_ts, to_ts=to_ts)

    def ab_pair(label: str, sql_a: str, sql_b: str) -> dict[str, Any]:
        # Warmup once per side before alternating trials.
        run_sql(base_url, promoted_token, sql_a)
        run_sql(base_url, variant_token, sql_b)
        lat_a: list[float] = []
        lat_b: list[float] = []
        rows_a: set[int] = set()
        rows_b: set[int] = set()
        err_a = 0
        err_b = 0
        for _ in range(trials):
            ms_a, rc_a, ok_a = run_sql(base_url, promoted_token, sql_a)
            ms_b, rc_b, ok_b = run_sql(base_url, variant_token, sql_b)
            lat_a.append(ms_a)
            lat_b.append(ms_b)
            rows_a.add(rc_a)
            rows_b.add(rc_b)
            if not ok_a:
                err_a += 1
            if not ok_b:
                err_b += 1
        med_a = statistics.median(lat_a)
        med_b = statistics.median(lat_b)
        return {
            "query": label,
            "trials": trials,
            "promoted_median_ms": round(med_a, 2),
            "promoted_range_ms": [round(min(lat_a), 2), round(max(lat_a), 2)],
            "promoted_errors": err_a,
            "promoted_row_counts": sorted(rows_a),
            "variant_median_ms": round(med_b, 2),
            "variant_range_ms": [round(min(lat_b), 2), round(max(lat_b), 2)],
            "variant_errors": err_b,
            "variant_row_counts": sorted(rows_b),
            "speedup_ratio": round(med_b / max(med_a, 0.01), 2),
        }

    return {
        "point_lookup": ab_pair("point_lookup_user_id", point_promoted_sql, point_variant_sql),
        "group_by_workflow": ab_pair("group_by_workflow", agg_promoted_sql, agg_variant_sql),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:18095")
    parser.add_argument("--write-url", default=None, help="Writer endpoint (defaults to --base-url)")
    parser.add_argument("--read-url", default=None, help="Reader endpoint (defaults to --base-url)")
    parser.add_argument("--admin-key", default="dev-admin")
    parser.add_argument("--assertion-secret", default="dev-assertion")
    parser.add_argument("--data-root", default="/tmp/thelake-bench-data")
    parser.add_argument("--profile", choices=sorted(PROFILES.keys()), default="tool_agent")
    parser.add_argument("--sessions", type=int, default=40)
    parser.add_argument("--batch-sessions", type=int, default=1, help="Sessions per POST /v1/traces batch")
    parser.add_argument("--days", type=int, default=1, help="Spread sessions across N days")
    parser.add_argument("--entropy", choices=["realistic", "repetitive"], default="realistic")
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--read-trials", type=int, default=3)
    parser.add_argument("--skip-variant-ingest", action="store_true", help="Skip duplicate unpromoted workspace ingest")
    parser.add_argument("--ingest-only", action="store_true", help="Run ingest benchmark only (skip reads and SQL)")
    parser.add_argument("--ingest-workspaces", type=int, default=1, help="Split ingest across N workspaces in parallel")
    parser.add_argument("--services", type=int, default=1, help="Simulate N services sending interleaved spans per trace")
    parser.add_argument("--traces-per-session", type=int, default=None, help="Override traces per session")
    parser.add_argument("--spans-per-service", type=int, default=None, help="Spans per service per trace when --services > 1")
    parser.add_argument("--batch-spans", type=int, default=500, help="Spans per POST /v1/traces in --services > 1 mode")
    parser.add_argument("--req-body-bytes", type=int, default=None, help="Override request body bytes per span")
    parser.add_argument("--resp-body-bytes", type=int, default=None, help="Override response body bytes per span")
    parser.add_argument("--no-keepalive", action="store_true", help="Set Connection: close for L4 Service load balancing")
    parser.add_argument("--format", choices=["protobuf", "json"], default="protobuf", help="OTLP wire encoding")
    parser.add_argument("--stress-seconds", type=int, default=0, help="Run continuous high-ingest + low-query stress test for N seconds")
    parser.add_argument("--query-concurrency", type=int, default=2, help="Background query workers during --stress-seconds")
    parser.add_argument("--pid", type=int, default=None)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    write_url = (args.write_url or args.base_url).rstrip("/")
    read_url = (args.read_url or args.base_url).rstrip("/")

    profile = PROFILES[args.profile]
    now = datetime.now(timezone.utc)
    from_ts = (now - timedelta(days=args.days, hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    to_ts = (now + timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    from_rfc = (now - timedelta(days=args.days, hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    to_rfc = (now + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    now_ns = int(now.timestamp() * 1_000_000_000)

    if args.stress_seconds > 0:
        from collections import deque
        ws_id, tok, data_path = provision_workspace(
            base_url=write_url,
            admin_key=args.admin_key,
            assertion_secret=args.assertion_secret,
            data_root=args.data_root,
            tag="stress",
        )
        apply_promotion(write_url, tok)

        # Varied real-world multi-action, multi-service session shapes (48..384 spans/session).
        stress_profiles = [
            PayloadProfile("stress_4x12", traces_per_session=4, spans_per_trace=12, request_body_bytes=2048, response_body_bytes=6144),
            PayloadProfile("stress_8x16", traces_per_session=8, spans_per_trace=16, request_body_bytes=2048, response_body_bytes=6144),
            PayloadProfile("stress_12x20", traces_per_session=12, spans_per_trace=20, request_body_bytes=2048, response_body_bytes=6144),
            PayloadProfile("stress_16x24", traces_per_session=16, spans_per_trace=24, request_body_bytes=2048, response_body_bytes=6144),
            PayloadProfile("stress_20x16", traces_per_session=20, spans_per_trace=16, request_body_bytes=2048, response_body_bytes=6144),
            PayloadProfile("stress_6x32", traces_per_session=6, spans_per_trace=32, request_body_bytes=2048, response_body_bytes=6144),
        ]
        workflows = ["checkout", "search", "booking", "support"]
        users = [f"user-{i:03d}" for i in range(40)]
        headers_base = {"Authorization": f"Bearer {tok}"}
        if args.no_keepalive:
            headers_base["Connection"] = "close"

        # Pre-generate a pool of 24 encoded payloads (4 per shape) and mutate only IDs/timestamps per send?
        # Even simpler: build_payload_session + encode_otlp_payload per send on worker threads keeps unique IDs.
        t_start = time.perf_counter()
        deadline = t_start + args.stress_seconds
        driver_pid = args.pid or os.getpid()
        dj0 = read_jiffies(driver_pid)

        stats_lock = threading.Lock()
        ingest_latencies: list[float] = []
        ingest_errors = 0
        ingest_ok = 0
        ingest_spans = 0
        ingest_raw_bytes = 0
        ingest_body_bytes = 0
        seq_counter = 0

        query_latencies: list[float] = []
        query_errors = 0
        query_ok = 0
        sql_latencies: list[float] = []
        sql_errors = 0
        sql_ok = 0

        recent_manifests: deque[tuple[float, SessionManifest]] = deque(maxlen=500)
        last_manifest: SessionManifest | None = None
        buckets: list[dict[str, Any]] = []
        stop_event = threading.Event()

        def ingest_worker(worker_id: int) -> None:
            nonlocal ingest_errors, ingest_ok, ingest_spans, ingest_raw_bytes, ingest_body_bytes, seq_counter, last_manifest
            sess = requests.Session()
            while not stop_event.is_set() and time.perf_counter() < deadline:
                with stats_lock:
                    idx = seq_counter
                    seq_counter += 1
                prof = stress_profiles[idx % len(stress_profiles)]
                # 80% in current flying hour (0..45m ago), 20% in previous hour (70..110m ago)
                cur_ns = int(time.time() * 1_000_000_000)
                if idx % 5 == 0:
                    offset_s = 4200 + (idx % 2400)
                else:
                    offset_s = idx % 2700
                ts_ns = cur_ns - offset_s * 1_000_000_000
                body, manifest = build_payload_session(
                    profile=prof,
                    session_idx=idx,
                    user_id=users[idx % len(users)],
                    workflow=workflows[idx % len(workflows)],
                    now_ns=ts_ns,
                    entropy=args.entropy,
                )
                raw_len = len(json.dumps(body).encode("utf-8"))
                payload, ctype = encode_otlp_payload(body, args.format)
                req_headers = {**headers_base, "Content-Type": ctype}
                t0 = time.perf_counter()
                ok = False
                try:
                    resp = sess.post(f"{write_url}/v1/traces", data=payload, headers=req_headers, timeout=60)
                    ok = resp.status_code < 300
                except Exception:
                    ok = False
                dt_ms = (time.perf_counter() - t0) * 1000.0
                with stats_lock:
                    ingest_latencies.append(dt_ms)
                    if ok:
                        ingest_ok += 1
                        ingest_spans += manifest.expected_spans
                        ingest_raw_bytes += raw_len
                        ingest_body_bytes += manifest.expected_body_bytes
                        recent_manifests.append((time.perf_counter(), manifest))
                        last_manifest = manifest
                    else:
                        ingest_errors += 1

        def query_worker(worker_id: int) -> None:
            nonlocal query_errors, query_ok, sql_errors, sql_ok
            sess = requests.Session()
            q_idx = 0
            while not stop_event.is_set() and time.perf_counter() < deadline:
                time.sleep(0.25)
                candidate: SessionManifest | None = None
                now_p = time.perf_counter()
                with stats_lock:
                    eligible = [m for ts, m in recent_manifests if now_p - ts >= 12.0]
                    if eligible:
                        candidate = eligible[q_idx % len(eligible)]
                if candidate is None:
                    continue
                q_idx += 1
                if q_idx % 4 == 0:
                    now_utc = datetime.now(timezone.utc)
                    sql_from = (now_utc - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
                    sql_to = (now_utc + timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
                    sql = load_sql("stress_workflow_counts.sql", from_ts=sql_from, to_ts=sql_to)
                    t0 = time.perf_counter()
                    try:
                        resp = sess.post(
                            f"{read_url}/v1/query/sql",
                            json={"sql": sql, "workspace_id": ws_id},
                            headers=headers_base,
                            timeout=60,
                        )
                        ok = resp.status_code == 200
                    except Exception:
                        ok = False
                    dt_ms = (time.perf_counter() - t0) * 1000.0
                    with stats_lock:
                        sql_latencies.append(dt_ms)
                        if ok:
                            sql_ok += 1
                        else:
                            sql_errors += 1
                else:
                    t0 = time.perf_counter()
                    try:
                        resp = sess.get(
                            f"{read_url}/v1/sessions/{candidate.session_id}",
                            headers=headers_base,
                            timeout=60,
                        )
                        ok = resp.status_code == 200
                    except Exception:
                        ok = False
                    dt_ms = (time.perf_counter() - t0) * 1000.0
                    with stats_lock:
                        query_latencies.append(dt_ms)
                        if ok:
                            query_ok += 1
                        else:
                            query_errors += 1

        def sampler() -> None:
            prev_t = t_start
            prev_raw = 0
            prev_spans = 0
            prev_err = 0
            prev_q = 0
            prev_q_err = 0
            while not stop_event.wait(60.0):
                now_p = time.perf_counter()
                with stats_lock:
                    cur_raw = ingest_raw_bytes
                    cur_spans = ingest_spans
                    cur_err = ingest_errors
                    cur_q = query_ok + sql_ok
                    cur_q_err = query_errors + sql_errors
                dt = max(now_p - prev_t, 1e-6)
                buckets.append({
                    "elapsed_s": round(now_p - t_start, 1),
                    "ingest_mb_s": round(((cur_raw - prev_raw) / (1024 * 1024)) / dt, 2),
                    "ingest_spans_s": round((cur_spans - prev_spans) / dt, 1),
                    "ingest_errors": cur_err - prev_err,
                    "query_qps": round((cur_q - prev_q) / dt, 2),
                    "query_errors": cur_q_err - prev_q_err,
                })
                prev_t, prev_raw, prev_spans, prev_err, prev_q, prev_q_err = now_p, cur_raw, cur_spans, cur_err, cur_q, cur_q_err

        sampler_thread = threading.Thread(target=sampler, daemon=True)
        sampler_thread.start()
        with ThreadPoolExecutor(max_workers=args.concurrency + max(1, args.query_concurrency)) as pool:
            futs = [pool.submit(ingest_worker, i) for i in range(args.concurrency)]
            futs += [pool.submit(query_worker, i) for i in range(max(1, args.query_concurrency))]
            for f in futs:
                f.result()
        stop_event.set()
        wall_s = time.perf_counter() - t_start

        drain_start = time.perf_counter()
        if last_manifest is not None and ingest_errors == 0:
            wait_until_session_readable(read_url=read_url, token=tok, manifest=last_manifest, timeout_s=120.0)
        drain_s = time.perf_counter() - drain_start
        durable_wall_s = wall_s + drain_s
        dj1 = read_jiffies(driver_pid)
        driver_cpu_cores = cpu_ratio(dj0, dj1, wall_s) if (dj0 is not None and dj1 is not None) else None

        # Verify a sample of 50 ingested sessions for completeness.
        sample_manifests = [m for _, m in list(recent_manifests)[-50:]]
        verify_res = bench_read_by_session(
            base_url=read_url,
            token=tok,
            manifests=sample_manifests,
            concurrency=8,
            pid=driver_pid,
            no_keepalive=args.no_keepalive,
        ) if sample_manifests else None

        raw_mb = ingest_raw_bytes / (1024 * 1024)
        report = {
            "mode": "stress_high_ingest_low_query",
            "stress_seconds": args.stress_seconds,
            "workspace_id": ws_id,
            "ingest": {
                "wall_s": round(wall_s, 3),
                "drain_s": round(drain_s, 3),
                "durable_wall_s": round(durable_wall_s, 3),
                "sessions_ok": ingest_ok,
                "errors": ingest_errors,
                "spans": ingest_spans,
                "raw_json_mb": round(raw_mb, 3),
                "body_mb": round(ingest_body_bytes / (1024 * 1024), 3),
                "http_throughput_mb_s": round(raw_mb / max(wall_s, 1e-6), 3),
                "durable_throughput_mb_s": round(raw_mb / max(durable_wall_s, 1e-6), 3),
                "spans_per_s": round(ingest_spans / max(wall_s, 1e-6), 1),
                "driver_cpu_cores": round(driver_cpu_cores, 3) if driver_cpu_cores is not None else None,
                **summarize(ingest_latencies),
            },
            "background_query": {
                "session_get_ok": query_ok,
                "session_get_errors": query_errors,
                **summarize(query_latencies),
                "sql_ok": sql_ok,
                "sql_errors": sql_errors,
                "sql_p50_ms": summarize(sql_latencies).get("p50_ms"),
                "sql_p95_ms": summarize(sql_latencies).get("p95_ms"),
            },
            "minute_buckets": buckets,
            "end_completeness_sample_50": verify_res,
        }
        text = json.dumps(report, indent=2)
        print(text)
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(text + "\n")
        return

    if args.ingest_only:
        ws_count = max(1, args.ingest_workspaces)
        ws_list = [
            provision_workspace(
                base_url=write_url,
                admin_key=args.admin_key,
                assertion_secret=args.assertion_secret,
                data_root=args.data_root,
                tag=f"ing{idx}",
            )
            for idx in range(ws_count)
        ]
        for _, tok, _ in ws_list:
            apply_promotion(write_url, tok)

        workflows = ["checkout", "search", "booking", "support"]
        users = [f"user-{i:03d}" for i in range(20)]
        day_span_ns = max(1, args.days) * 86_400 * 1_000_000_000
        req_bytes = args.req_body_bytes if args.req_body_bytes is not None else profile.request_body_bytes
        resp_bytes = args.resp_body_bytes if args.resp_body_bytes is not None else profile.response_body_bytes

        if args.services > 1:
            num_services = args.services
            traces_per_sess = args.traces_per_session if args.traces_per_session is not None else profile.traces_per_session
            spans_per_svc = args.spans_per_service if args.spans_per_service is not None else max(1, profile.spans_per_trace)
            batch_spans = max(1, args.batch_spans)

            body_pool = [
                (
                    _make_json_body(req_bytes, f"pool-{k}", "request", entropy=args.entropy),
                    _make_json_body(resp_bytes, f"pool-{k}", "response", entropy=args.entropy),
                )
                for k in range(256)
            ]
            body_pair_bytes = len(body_pool[0][0]) + len(body_pool[0][1])

            session_plans = []
            for i in range(args.sessions):
                sid = f"bench-dist-{i:06d}-{uuid.uuid4().hex[:8]}"
                s_base_ns = now_ns - int((i / max(args.sessions, 1)) * day_span_ns)
                trace_ids = [os.urandom(16).hex() for _ in range(traces_per_sess)]
                session_plans.append((sid, users[i % len(users)], workflows[i % len(workflows)], s_base_ns, trace_ids))

            spans_per_session = traces_per_sess * num_services * spans_per_svc
            last_sid, last_uid, last_wf, _, _ = session_plans[-1]
            last_manifest = SessionManifest(
                session_id=last_sid,
                user_id=last_uid,
                workflow=last_wf,
                expected_spans=spans_per_session,
                expected_body_bytes=spans_per_session * body_pair_bytes,
            )

            # Build per-service span slices so each trace's spans are split across N services and interleaved.
            work_items: list[tuple[str, int, list[tuple[int, int, int]]]] = []
            for svc_idx in range(num_services):
                cur_slice: list[tuple[int, int, int]] = []
                for s_idx in range(args.sessions):
                    for t_idx in range(traces_per_sess):
                        cur_slice.append((s_idx, t_idx, svc_idx))
                        if len(cur_slice) * spans_per_svc >= batch_spans:
                            _, tok, _ = ws_list[s_idx % ws_count]
                            work_items.append((tok, svc_idx, cur_slice))
                            cur_slice = []
                if cur_slice:
                    _, tok, _ = ws_list[cur_slice[-1][0] % ws_count]
                    work_items.append((tok, svc_idx, cur_slice))

            # Interleave services round-robin so concurrent workers hit different services for active sessions.
            by_svc: list[list[tuple[str, int, list[tuple[int, int, int]]]]] = [[] for _ in range(num_services)]
            for item in work_items:
                by_svc[item[1]].append(item)
            interleaved: list[tuple[str, int, list[tuple[int, int, int]]]] = []
            max_len = max((len(v) for v in by_svc), default=0)
            for round_idx in range(max_len):
                for svc_idx in range(num_services):
                    if round_idx < len(by_svc[svc_idx]):
                        interleaved.append(by_svc[svc_idx][round_idx])

            def build_dist_payload(item: tuple[str, int, list[tuple[int, int, int]]]) -> tuple[str, bytes, int, int]:
                tok, svc_idx, specs = item
                svc_name = f"svc-{svc_idx:02d}"
                spans_list = []
                b_bytes = 0
                for s_idx, t_idx, _ in specs:
                    sid, uid, wf, s_base_ns, trace_ids = session_plans[s_idx]
                    tid = trace_ids[t_idx]
                    t_base_ns = s_base_ns - (traces_per_sess - t_idx) * 1_000_000_000
                    for sp_idx in range(spans_per_svc):
                        req_b, resp_b = body_pool[(s_idx + t_idx + svc_idx + sp_idx) & 255]
                        b_bytes += len(req_b) + len(resp_b)
                        spans_list.append({
                            "traceId": tid,
                            "spanId": f"{svc_idx:02x}{t_idx:02x}{sp_idx:04x}{s_idx & 0xffffffff:08x}",
                            "parentSpanId": "" if (svc_idx == 0 and sp_idx == 0) else f"00{t_idx:02x}0000{s_idx & 0xffffffff:08x}",
                            "name": f"{svc_name}.op.{sp_idx}",
                            "kind": 1,
                            "startTimeUnixNano": str(t_base_ns + (svc_idx * spans_per_svc + sp_idx) * 1_000_000),
                            "endTimeUnixNano": str(t_base_ns + (svc_idx * spans_per_svc + sp_idx + 1) * 1_000_000),
                            "attributes": [
                                {"key": "sp.session.id", "value": {"stringValue": sid}},
                                {"key": "sp.user.id", "value": {"stringValue": uid}},
                                {"key": "sp.workflow", "value": {"stringValue": wf}},
                                {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-4o"}},
                                {"key": "http.request.method", "value": {"stringValue": "POST"}},
                                {"key": "http.request.path", "value": {"stringValue": f"/{svc_name}/handle"}},
                                {"key": "http.response.status_code", "value": {"intValue": "200"}},
                                {"key": "http.request.body", "value": {"stringValue": req_b}},
                                {"key": "http.response.body", "value": {"stringValue": resp_b}},
                            ],
                            "status": {"code": 1, "message": ""},
                        })
                payload, _ = encode_otlp_payload({
                    "resourceSpans": [{
                        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": svc_name}}]},
                        "scopeSpans": [{"scope": {"name": "bench.distributed"}, "spans": spans_list}],
                    }]
                }, args.format)
                return tok, payload, len(spans_list), b_bytes

            # Pre-encode all payloads before timing so client serialization does not cap ingest.
            prepared_items = [build_dist_payload(item) for item in interleaved]
            del interleaved, work_items, by_svc, session_plans, body_pool

            latencies: list[float] = []
            errors = 0
            raw_json_bytes = 0
            total_spans = 0
            total_body_bytes = 0
            lock = threading.Lock()
            local = threading.local()
            dist_content_type = "application/x-protobuf" if args.format == "protobuf" else "application/json"

            def get_sess_dist() -> requests.Session:
                if not hasattr(local, "s"):
                    local.s = requests.Session()
                return local.s

            def send_dist(item: tuple[str, bytes, int, int]) -> None:
                nonlocal errors, raw_json_bytes, total_spans, total_body_bytes
                tok, payload, span_count, b_bytes = item
                t0 = time.perf_counter()
                ok = False
                try:
                    headers = {"X-Softprobe-Assertion": tok, "Content-Type": dist_content_type}
                    if args.no_keepalive:
                        headers["Connection"] = "close"
                    r = get_sess_dist().post(f"{write_url}/v1/traces", headers=headers, data=payload, timeout=120)
                    ok = r.status_code < 300
                except requests.RequestException:
                    ok = False
                ms = (time.perf_counter() - t0) * 1000
                with lock:
                    latencies.append(ms)
                    if ok:
                        raw_json_bytes += len(payload)
                        total_spans += span_count
                        total_body_bytes += b_bytes
                    else:
                        errors += 1

            driver_pid = os.getpid()
            dj0 = read_jiffies(driver_pid)
            t_start = time.perf_counter()
            with ThreadPoolExecutor(max_workers=args.concurrency) as ex:
                futs = [ex.submit(send_dist, item) for item in prepared_items]
                for f in as_completed(futs):
                    f.result()
            wall_s = time.perf_counter() - t_start
            dj1 = read_jiffies(driver_pid)
            driver_cpu_cores = cpu_ratio(dj0, dj1, wall_s) if (dj0 is not None and dj1 is not None) else None

            drain_start = time.perf_counter()
            if errors == 0:
                wait_until_session_readable(read_url=read_url, token=ws_list[-1][1], manifest=last_manifest)
            drain_s = time.perf_counter() - drain_start
            durable_wall_s = wall_s + drain_s
            raw_mb = raw_json_bytes / (1024 * 1024)
            report = {
                "mode": "ingest_distributed",
                "format": args.format,
                "ingest_workspaces": ws_count,
                "services": num_services,
                "sessions": args.sessions,
                "traces_per_session": traces_per_sess,
                "spans_per_service": spans_per_svc,
                "posts": len(prepared_items),
                "concurrency": args.concurrency,
                "wall_s": round(wall_s, 3),
                "drain_s": round(drain_s, 3),
                "durable_wall_s": round(durable_wall_s, 3),
                "errors": errors,
                "spans": total_spans,
                "raw_json_mb": round(raw_mb, 3),
                "throughput_mb_s": round(raw_mb / max(wall_s, 1e-6), 3),
                "durable_throughput_mb_s": round(raw_mb / max(durable_wall_s, 1e-6), 3),
                "spans_per_s": round(total_spans / max(wall_s, 1e-6), 1),
                "durable_spans_per_s": round(total_spans / max(durable_wall_s, 1e-6), 1),
                "driver_cpu_cores": round(driver_cpu_cores, 3) if driver_cpu_cores is not None else None,
                **summarize(latencies),
            }
            text = json.dumps(report, indent=2)
            print(text)
            if args.out:
                args.out.parent.mkdir(parents=True, exist_ok=True)
                args.out.write_text(text + "\n")
            return

        dataset = [
            build_payload_session(
                profile=profile,
                session_idx=i,
                user_id=users[i % len(users)],
                workflow=workflows[i % len(workflows)],
                now_ns=now_ns - int((i / max(args.sessions, 1)) * day_span_ns),
                entropy=args.entropy,
            )
            for i in range(args.sessions)
        ]
        batches = batch_payload_sessions(dataset, args.batch_sessions)
        encoded_items = []
        for idx, (body, span_count, body_bytes) in enumerate(batches):
            ws_id, tok, _ = ws_list[idx % ws_count]
            sess_idx = min(len(dataset) - 1, idx * max(1, args.batch_sessions))
            encoded_items.append(
                (tok, json.dumps(body, separators=(",", ":")).encode(), span_count, body_bytes, dataset[sess_idx][1])
            )

        latencies: list[float] = []
        errors = 0
        raw_json_bytes = 0
        total_spans = 0
        total_body_bytes = 0
        last_by_tok: dict[str, SessionManifest] = {}
        for tok, _, _, _, manifest in encoded_items:
            last_by_tok[tok] = manifest
        lock = threading.Lock()
        local = threading.local()

        def get_sess_ing() -> requests.Session:
            if not hasattr(local, "s"):
                local.s = requests.Session()
            return local.s

        def send_ws(item: tuple[str, bytes, int, int, SessionManifest]) -> None:
            nonlocal errors, raw_json_bytes, total_spans, total_body_bytes
            tok, encoded, span_count, body_bytes, _ = item
            t0 = time.perf_counter()
            ok = False
            try:
                headers = {"X-Softprobe-Assertion": tok, "Content-Type": "application/json"}
                if args.no_keepalive:
                    headers["Connection"] = "close"
                r = get_sess_ing().post(f"{write_url}/v1/traces", headers=headers, data=encoded, timeout=120)
                ok = r.status_code < 300
            except requests.RequestException:
                ok = False
            ms = (time.perf_counter() - t0) * 1000
            with lock:
                latencies.append(ms)
                if ok:
                    raw_json_bytes += len(encoded)
                    total_spans += span_count
                    total_body_bytes += body_bytes
                else:
                    errors += 1

        driver_pid = os.getpid()
        dj0 = read_jiffies(driver_pid)
        t_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=args.concurrency) as ex:
            futs = [ex.submit(send_ws, item) for item in encoded_items]
            for f in as_completed(futs):
                f.result()
        wall_s = time.perf_counter() - t_start
        dj1 = read_jiffies(driver_pid)
        driver_cpu_cores = cpu_ratio(dj0, dj1, wall_s) if (dj0 is not None and dj1 is not None) else None

        drain_start = time.perf_counter()
        if errors == 0:
            with ThreadPoolExecutor(max_workers=ws_count) as ex:
                futs = [
                    ex.submit(
                        wait_until_session_readable,
                        read_url=read_url,
                        token=tok,
                        manifest=manifest,
                    )
                    for tok, manifest in last_by_tok.items()
                ]
                for f in as_completed(futs):
                    f.result()
        drain_s = time.perf_counter() - drain_start
        durable_wall_s = wall_s + drain_s
        raw_mb = raw_json_bytes / (1024 * 1024)
        report = {
            "mode": "ingest_only",
            "ingest_workspaces": ws_count,
            "sessions": args.sessions,
            "batch_sessions": args.batch_sessions,
            "concurrency": args.concurrency,
            "wall_s": round(wall_s, 3),
            "drain_s": round(drain_s, 3),
            "durable_wall_s": round(durable_wall_s, 3),
            "errors": errors,
            "spans": total_spans,
            "raw_json_mb": round(raw_mb, 3),
            "throughput_mb_s": round(raw_mb / max(wall_s, 1e-6), 3),
            "durable_throughput_mb_s": round(raw_mb / max(durable_wall_s, 1e-6), 3),
            "spans_per_s": round(total_spans / max(wall_s, 1e-6), 1),
            "durable_spans_per_s": round(total_spans / max(durable_wall_s, 1e-6), 1),
            "driver_cpu_cores": round(driver_cpu_cores, 3) if driver_cpu_cores is not None else None,
            **summarize(latencies),
        }
        text = json.dumps(report, indent=2)
        print(text)
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(text + "\n")
        return

    ws_prom_id, tok_prom, path_prom = provision_workspace(
        base_url=write_url,
        admin_key=args.admin_key,
        assertion_secret=args.assertion_secret,
        data_root=args.data_root,
        tag="prom",
    )
    apply_promotion(write_url, tok_prom)

    ws_var_id = None
    tok_var = tok_prom
    path_var = None
    if not args.skip_variant_ingest:
        ws_var_id, tok_var, path_var = provision_workspace(
            base_url=write_url,
            admin_key=args.admin_key,
            assertion_secret=args.assertion_secret,
            data_root=args.data_root,
            tag="var",
        )

    workflows = ["checkout", "search", "booking", "support"]
    users = [f"user-{i:03d}" for i in range(20)]
    day_span_ns = max(1, args.days) * 86_400 * 1_000_000_000
    dataset = [
        build_payload_session(
            profile=profile,
            session_idx=i,
            user_id=users[i % len(users)],
            workflow=workflows[i % len(workflows)],
            now_ns=now_ns - int((i / max(args.sessions, 1)) * day_span_ns),
            entropy=args.entropy,
        )
        for i in range(args.sessions)
    ]

    ingest_prom = ingest_sessions(
        base_url=write_url,
        token=tok_prom,
        sessions=dataset,
        concurrency=args.concurrency,
        pid=args.pid,
        batch_sessions=args.batch_sessions,
        no_keepalive=args.no_keepalive,
        read_url_for_drain=read_url,
        payload_format=args.format,
    )
    ingest_var = None
    if not args.skip_variant_ingest:
        time.sleep(2.0)
        ingest_var = ingest_sessions(
            base_url=write_url,
            token=tok_var,
            sessions=dataset,
            concurrency=args.concurrency,
            pid=args.pid,
            batch_sessions=args.batch_sessions,
            no_keepalive=args.no_keepalive,
            read_url_for_drain=read_url,
            payload_format=args.format,
        )

    rebuild_prom_ms = rebuild_summary(read_url, tok_prom, from_rfc, to_rfc)
    rebuild_var_ms = rebuild_summary(read_url, tok_var, from_rfc, to_rfc) if not args.skip_variant_ingest else None

    manifests = [m for _, m in dataset]
    read_cold = bench_read_by_session(
        base_url=read_url,
        token=tok_prom,
        manifests=manifests,
        concurrency=args.concurrency,
        pid=args.pid,
        no_keepalive=args.no_keepalive,
    )
    warm_runs = [
        bench_read_by_session(
            base_url=read_url,
            token=tok_prom,
            manifests=manifests,
            concurrency=args.concurrency,
            pid=args.pid,
            no_keepalive=args.no_keepalive,
        )
        for _ in range(max(1, args.read_trials))
    ]
    warm_mb_s = [r["throughput_mb_s"] for r in warm_runs]
    warm_qps = [r["qps"] for r in warm_runs]
    warm_p50 = [r["p50_ms"] for r in warm_runs]
    read_warm = {
        **warm_runs[-1],
        "trials": len(warm_runs),
        "throughput_mb_s_median": round(statistics.median(warm_mb_s), 3),
        "throughput_mb_s_range": [round(min(warm_mb_s), 3), round(max(warm_mb_s), 3)],
        "qps_median": round(statistics.median(warm_qps), 2),
        "p50_ms_median": round(statistics.median(warm_p50), 2),
        "p50_ms_range": [round(min(warm_p50), 2), round(max(warm_p50), 2)],
    }

    ab_queries = bench_promoted_vs_variant(
        base_url=read_url,
        promoted_token=tok_prom,
        variant_token=tok_var,
        target_user=users[0],
        from_ts=from_ts,
        to_ts=to_ts,
        trials=args.trials,
    )

    single_day_from = (now - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
    single_day_sql = load_sql(
        "single_day_span_count.sql",
        from_ts=single_day_from,
        to_ts=to_ts,
        target_user=users[0],
    )
    pruning_ms, pruning_rows, pruning_ok = run_sql(read_url, tok_prom, single_day_sql)

    try:
        r_desc = requests.post(
            f"{read_url}/v1/query/sql",
            headers={"X-Softprobe-Assertion": tok_var, "Content-Type": "application/json"},
            json={"sql": "DESCRIBE traces"},
            timeout=30,
        )
        attr_type = "unknown"
        if r_desc.status_code == 200:
            for row in r_desc.json().get("rows", []):
                if row and row[0] == "attributes":
                    attr_type = str(row[1])
                    break
    except requests.RequestException:
        attr_type = "unknown"

    disk_prom = dir_bytes(path_prom)
    disk_var = dir_bytes(path_var) if path_var else 0
    raw_bytes = int(ingest_prom["raw_json_mb"] * 1024 * 1024)

    report = {
        "profile": profile.__dict__,
        "format": args.format,
        "sessions": args.sessions,
        "batch_sessions": args.batch_sessions,
        "days": args.days,
        "entropy": args.entropy,
        "concurrency": args.concurrency,
        "trials": args.trials,
        "write_url": write_url,
        "read_url": read_url,
        "attributes_column_type": attr_type,
        "workspaces": {"promoted": ws_prom_id, "variant": ws_var_id},
        "ingest_promoted": ingest_prom,
        "ingest_variant": ingest_var,
        "summary_rebuild_ms": {"promoted": rebuild_prom_ms, "variant": rebuild_var_ms},
        "read_by_session_cold": read_cold,
        "read_by_session_warm": read_warm,
        "single_day_pruning_query": {
            "ms": round(pruning_ms, 2),
            "rows": pruning_rows,
            "ok": pruning_ok,
        },
        "promoted_vs_variant_queries": ab_queries,
        "storage": {
            "promoted_disk_mb": round(disk_prom / (1024 * 1024), 3) if disk_prom else None,
            "variant_disk_mb": round(disk_var / (1024 * 1024), 3) if disk_var else None,
            "raw_json_mb": ingest_prom["raw_json_mb"],
            "compression_ratio_vs_json": round(raw_bytes / disk_prom, 2) if disk_prom else None,
        },
    }

    text = json.dumps(report, indent=2)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")


if __name__ == "__main__":
    main()
