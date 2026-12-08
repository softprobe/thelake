"""Unit tests for bench_session_storage.py."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

_PERF_DIR = Path(__file__).resolve().parent
if str(_PERF_DIR) not in sys.path:
    sys.path.insert(0, str(_PERF_DIR))

from bench_session_storage import (  # noqa: E402
    PROFILES,
    batch_payload_sessions,
    build_payload_session,
    mint_assertion,
)


class BenchSessionStorageTests(unittest.TestCase):
    def test_build_payload_session_has_exact_bodies_and_attributes(self):
        profile = PROFILES["small_chat"]
        body, manifest = build_payload_session(
            profile=profile,
            session_idx=7,
            user_id="user-007",
            workflow="checkout",
            now_ns=1_700_000_000_000_000_000,
        )
        spans = body["resourceSpans"][0]["scopeSpans"][0]["spans"]
        self.assertEqual(len(spans), manifest.expected_spans)
        self.assertEqual(len(spans), profile.traces_per_session * profile.spans_per_trace)

        total_bytes = 0
        for sp in spans:
            attrs = {a["key"]: a["value"].get("stringValue") for a in sp["attributes"]}
            self.assertEqual(attrs["sp.session.id"], manifest.session_id)
            self.assertEqual(attrs["sp.user.id"], "user-007")
            self.assertEqual(attrs["sp.workflow"], "checkout")
            req = attrs["http.request.body"]
            resp = attrs["http.response.body"]
            self.assertGreaterEqual(len(req), profile.request_body_bytes)
            self.assertGreaterEqual(len(resp), profile.response_body_bytes)
            json.loads(req)
            json.loads(resp)
            total_bytes += len(req) + len(resp)

        self.assertEqual(total_bytes, manifest.expected_body_bytes)

    def test_mint_assertion_has_three_jwt_parts(self):
        tok = mint_assertion("11111111-1111-1111-1111-111111111111", "dev-assertion")
        self.assertEqual(len(tok.split(".")), 3)

    def test_batch_payload_sessions_merges_spans_and_preserves_totals(self):
        profile = PROFILES["small_chat"]
        items = [
            build_payload_session(
                profile=profile,
                session_idx=i,
                user_id="user-001",
                workflow="search",
                now_ns=1_700_000_000_000_000_000 + i * 1_000_000_000,
                entropy="realistic",
            )
            for i in range(5)
        ]
        batches = batch_payload_sessions(items, batch_sessions=2)
        self.assertEqual(len(batches), 3)
        total_spans = sum(span_count for _, span_count, _ in batches)
        total_bytes = sum(body_bytes for _, _, body_bytes in batches)
        self.assertEqual(total_spans, sum(m.expected_spans for _, m in items))
        self.assertEqual(total_bytes, sum(m.expected_body_bytes for _, m in items))

    def test_realistic_payload_mimics_structured_llm_json_with_realistic_compression(self):
        import zlib

        body, _ = build_payload_session(
            profile=PROFILES["agent_16k"],
            session_idx=3,
            user_id="user-003",
            workflow="booking",
            now_ns=1_700_000_000_000_000_000,
            entropy="realistic",
        )
        spans = body["resourceSpans"][0]["scopeSpans"][0]["spans"]
        attrs0 = {a["key"]: a["value"].get("stringValue") for a in spans[0]["attributes"]}
        req = json.loads(attrs0["http.request.body"])
        resp = json.loads(attrs0["http.response.body"])
        self.assertIn("messages", req)
        self.assertGreaterEqual(len(req["messages"]), 2)
        self.assertEqual(resp["object"], "chat.completion")
        self.assertIn("results", resp)
        self.assertGreaterEqual(len(resp["results"]), 1)

        raw = json.dumps(body, separators=(",", ":")).encode()
        ratio = len(raw) / len(zlib.compress(raw, level=6))
        self.assertGreaterEqual(ratio, 2.0)
        self.assertLessEqual(ratio, 10.0)


if __name__ == "__main__":
    unittest.main()
