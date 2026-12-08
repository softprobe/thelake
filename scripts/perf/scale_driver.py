#!/usr/bin/env python3
"""Sustained single-workspace pre-encoded OTLP Protobuf ingest driver."""
from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

_SCRIPT_DIR = Path(__file__).absolute().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from bench_session_storage import (  # noqa: E402
    PROFILES,
    batch_payload_sessions,
    build_payload_session,
    encode_otlp_payload,
    mint_assertion,
    provision_workspace,
)
from percentiles import summarize  # noqa: E402
from process_cpu import cpu_ratio, read_jiffies  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--write-url", required=True)
    p.add_argument("--data-root", required=True)
    p.add_argument("--admin-key", default="dev-admin")
    p.add_argument("--assertion-secret", default="dev-assertion")
    p.add_argument("--duration-seconds", type=int, default=60)
    p.add_argument("--concurrency", type=int, default=32)
    p.add_argument("--batch-sessions", type=int, default=5)
    p.add_argument("--pool-batches", type=int, default=64)
    p.add_argument("--warmup-batches", type=int, default=16)
    p.add_argument("--workspace-id", default="")
    args = p.parse_args()

    if args.workspace_id:
        ws_id = args.workspace_id
        schema = f"bench_scale_{ws_id.replace('-', '')[:16]}"
        data_path = f"{args.data_root.rstrip('/')}/{schema}"
        r = requests.post(
            f"{args.write_url}/v1/workspaces",
            headers={"Authorization": f"Bearer {args.admin_key}", "Content-Type": "application/json"},
            json={
                "workspaceId": ws_id,
                "storageHints": {
                    "ducklakeMetadataSchema": schema,
                    "ducklakeDataPath": data_path,
                },
            },
            timeout=30,
        )
        if r.status_code not in (200, 201, 409):
            r.raise_for_status()
        token = mint_assertion(ws_id, args.assertion_secret)
    else:
        ws_id, token, _ = provision_workspace(
            base_url=args.write_url,
            admin_key=args.admin_key,
            assertion_secret=args.assertion_secret,
            data_root=args.data_root,
            tag="scale",
        )

    profile = PROFILES["tool_agent"]
    now_ns = int(time.time() * 1_000_000_000)
    users = [f"user-{i:02d}" for i in range(16)]
    workflows = ["booking", "refund", "search", "support"]

    total_sessions = args.pool_batches * args.batch_sessions
    raw_sessions = [
        build_payload_session(
            profile=profile,
            session_idx=i,
            user_id=users[i % len(users)],
            workflow=workflows[i % len(workflows)],
            now_ns=now_ns - (i % 3600) * 1_000_000_000,
            entropy="realistic",
        )
        for i in range(total_sessions)
    ]
    batched = batch_payload_sessions(raw_sessions, args.batch_sessions)
    encoded_pool: list[tuple[bytes, int, int, int]] = []
    content_type = "application/x-protobuf"
    for body, span_count, body_bytes in batched:
        raw_json_len = len(json.dumps(body).encode("utf-8"))
        payload, content_type = encode_otlp_payload(body, "protobuf")
        encoded_pool.append((payload, span_count, body_bytes, raw_json_len))

    headers = {
        "X-Softprobe-Assertion": token,
        "Content-Type": content_type,
        "Connection": "close",
    }

    # Warmup: ensure every writer pod initializes its CatalogPool and DDL before t_start.
    def send_warmup(i: int) -> bool:
        payload = encoded_pool[i % len(encoded_pool)][0]
        try:
            r = requests.post(
                f"{args.write_url}/v1/traces",
                headers=headers,
                data=payload,
                timeout=60,
            )
            return r.status_code < 300
        except Exception:
            return False

    with ThreadPoolExecutor(max_workers=min(args.concurrency, args.warmup_batches)) as ex:
        warmup_results = list(ex.map(send_warmup, range(args.warmup_batches)))
    warmup_ok = sum(1 for x in warmup_results if x)
    # Wait briefly for warmup flushes to settle before timed steady-state window.
    time.sleep(3.0)

    lock = threading.Lock()
    latencies: list[float] = []
    ok_count = 0
    err_count = 0
    status_counts: dict[str, int] = {}
    total_spans = 0
    total_raw_json_bytes = 0
    total_wire_bytes = 0
    seq = 0

    driver_pid = os.getpid()
    dj0 = read_jiffies(driver_pid)
    t_start = time.perf_counter()
    t_start_wall = time.time()
    deadline = t_start + args.duration_seconds

    def worker(wid: int) -> None:
        nonlocal ok_count, err_count, total_spans, total_raw_json_bytes, total_wire_bytes, seq
        sess = requests.Session()
        while time.perf_counter() < deadline:
            with lock:
                idx = seq
                seq += 1
            payload, span_count, _body_bytes, raw_json_len = encoded_pool[idx % len(encoded_pool)]
            t0 = time.perf_counter()
            code = "exc"
            ok = False
            try:
                r = sess.post(
                    f"{args.write_url}/v1/traces",
                    headers=headers,
                    data=payload,
                    timeout=60,
                )
                code = str(r.status_code)
                ok = r.status_code < 300
            except Exception as e:
                code = type(e).__name__
            dt_ms = (time.perf_counter() - t0) * 1000.0
            with lock:
                latencies.append(dt_ms)
                status_counts[code] = status_counts.get(code, 0) + 1
                if ok:
                    ok_count += 1
                    total_spans += span_count
                    total_raw_json_bytes += raw_json_len
                    total_wire_bytes += len(payload)
                else:
                    err_count += 1

    with ThreadPoolExecutor(max_workers=args.concurrency) as ex:
        futs = [ex.submit(worker, i) for i in range(args.concurrency)]
        for f in futs:
            f.result()

    wall_s = time.perf_counter() - t_start
    t_end_wall = time.time()
    dj1 = read_jiffies(driver_pid)
    driver_cpu = cpu_ratio(dj0, dj1, wall_s)

    # Wait 8s for final in-flight flushes (flushIntervalSeconds=1 + ~2-3s flush) to commit.
    time.sleep(8.0)

    out = {
        "workspace_id": ws_id,
        "duration_target_s": args.duration_seconds,
        "wall_s": round(wall_s, 3),
        "t_start_epoch": round(t_start_wall, 3),
        "t_end_epoch": round(t_end_wall, 3),
        "concurrency": args.concurrency,
        "warmup_ok": warmup_ok,
        "warmup_total": args.warmup_batches,
        "requests_ok": ok_count,
        "requests_err": err_count,
        "status_counts": status_counts,
        "spans": total_spans,
        "raw_json_mb": round(total_raw_json_bytes / (1024 * 1024), 3),
        "wire_mb": round(total_wire_bytes / (1024 * 1024), 3),
        "http_raw_mb_s": round((total_raw_json_bytes / (1024 * 1024)) / max(wall_s, 1e-6), 3),
        "http_spans_per_s": round(total_spans / max(wall_s, 1e-6), 1),
        "driver_cpu_cores": round(driver_cpu, 3) if driver_cpu is not None else None,
        "latency": summarize(latencies),
    }
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
