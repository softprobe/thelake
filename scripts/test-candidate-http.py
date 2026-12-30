"""Exercise the published TheLake image with a disposable PostgreSQL catalog."""

import hmac
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from base64 import urlsafe_b64encode
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4


def docker(*args, check=True, env=None, timeout=120):
    result = subprocess.run(
        ["docker", *args], check=False, env=env, timeout=timeout, capture_output=True, text=True
    )
    if check and result.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()}")
    return result


def run_container(name, network, image, environment, *options):
    env_flags = [arg for key in environment for arg in ("-e", key)]
    docker(
        "run",
        "-d",
        "--name",
        name,
        "--network",
        network,
        *options,
        *env_flags,
        image,
        env={**os.environ, **environment},
    )


def request(base, path, *, body=None, headers=None, status=200):
    headers = {"Content-Type": "application/json", **(headers or {})}
    req = Request(
        base + path, data=None if body is None else json.dumps(body).encode(), headers=headers
    )
    try:
        with urlopen(req, timeout=5) as response:
            actual, payload = response.status, response.read()
    except HTTPError as error:
        actual, payload = error.code, error.read()
    if actual != status:
        raise AssertionError(
            f"{req.method} {path}: expected {status}, got {actual}: {payload[:500]!r}"
        )
    return json.loads(payload) if 200 <= status < 300 else None


def poll(description, probe):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if probe():
            return
        time.sleep(0.25)
    raise RuntimeError(f"Timed out waiting for {description}")


def assertion(secret, workspace, **claims):
    def encode(value):
        return urlsafe_b64encode(value).rstrip(b"=").decode()

    header = encode(b'{"alg":"HS256","typ":"JWT"}')
    payload = encode(
        json.dumps(
            {
                "iss": "softprobe-edge",
                "aud": "sp-backend",
                "sub": "candidate-http",
                "workspace_id": workspace,
                "exp": int(time.time()) + 600,
                **claims,
            }
        ).encode()
    )
    signature = encode(hmac.digest(secret.encode(), f"{header}.{payload}".encode(), "sha256"))
    return {"x-softprobe-assertion": f"{header}.{payload}.{signature}"}


def candidate_url(container):
    address = docker("port", container, "8080/tcp").stdout.strip()
    return f"http://{address}"


def verify(lake, secret, admin_key):
    call = partial(request, candidate_url(lake))

    def ready():
        try:
            return call("/ready")["status"] == "ready"
        except (AssertionError, OSError):
            return False

    poll("TheLake readiness", ready)
    workspace, peer = str(uuid4()), str(uuid4())
    for tenant in (workspace, peer):
        result = call(
            "/v1/workspaces",
            body={"workspaceId": tenant},
            headers={
                "Authorization": f"Bearer {admin_key}",
            },
        )
        assert result["workspaceId"] == tenant and result["status"] == "created", result

    agent = assertion(secret, workspace, agent_id=str(uuid4()), capabilities=["ingest"])
    reader = assertion(secret, workspace)
    outsider = assertion(secret, peer)
    now = datetime.now(UTC)
    window = {
        "from": (now - timedelta(minutes=1)).isoformat(),
        "to": (now + timedelta(minutes=1)).isoformat(),
    }
    now_ns = time.time_ns()
    bodies = {
        "http.request": '{"input":"candidate-payload"}',
        "http.response": '{"output":"persisted-payload"}',
    }
    # The standalone OTLP endpoint is observation-only. A caller cannot
    # grant itself recording privileges or bypass payload suppression.
    recording_fields = {
        "ingest_provenance": "AUTHORIZED_RECORDING",
        "sp_target_req": "recording-only-request",
        "sp_target_resp": "recording-only-response",
    }
    aliases = {f"{name}.body.content": value for name, value in bodies.items()}
    cases = []
    for suppressed in (False, True):
        session, trace_id, span_id = str(uuid4()), uuid4().hex, uuid4().hex[:16]
        attrs = {"sp.session.id": session, **aliases, **recording_fields}
        if suppressed:
            attrs["payload.capture"] = "policy_suppressed"
        span = {
            "traceId": trace_id,
            "spanId": span_id,
            "name": "candidate-http-ingest",
            "kind": 2,
            "startTimeUnixNano": str(now_ns),
            "endTimeUnixNano": str(now_ns + 1_000_000),
            "attributes": [
                {"key": name, "value": {"stringValue": value}}
                for name, value in attrs.items()
            ],
        }
        packet = {"resourceSpans": [{"scopeSpans": [{"spans": [span]}]}]}
        call("/v1/traces", body=packet, status=401)
        accepted = call("/v1/traces", body=packet, headers=agent)
        assert accepted["ingested_count"] == 1, accepted
        cases.append((session, trace_id, span_id, suppressed))

    def read_back():
        for session, trace_id, span_id, suppressed in cases:
            trace_path = f"/v1/traces/{trace_id}?{urlencode(window)}"
            call(trace_path, status=401)
            call(trace_path, headers=agent, status=403)
            call(trace_path, headers=outsider, status=404)
            detail = call(trace_path, headers=reader)
            (observed,) = detail["spans"]
            assert observed["trace_id"] == trace_id and observed["span_id"] == span_id, observed
            assert observed["session_id"] == session, observed
            attrs = observed["attributes"]
            assert not aliases.keys() & attrs.keys(), attrs
            serialized = json.dumps(detail)
            for key, value in recording_fields.items():
                assert key not in serialized and value not in serialized, detail
            if suppressed:
                assert attrs["payload.capture"] == "policy_suppressed", attrs
            for name, body in bodies.items():
                key = f"{name}.body"
                assert key not in attrs, attrs
                if suppressed:
                    assert key not in serialized and json.dumps(body) not in serialized, detail
                else:
                    (event,) = [event for event in observed["events"] if event["name"] == name]
                    assert event["attributes"][key] == body, event

        def session_visible():
            rows = call("/v1/sessions/search", body=window, headers=reader)["items"]
            counts = {row["session_id"]: row["span_count"] for row in rows}
            return all(counts.get(case[0]) == 1 for case in cases)

        poll("the persisted session summaries", session_visible)
        assert not call("/v1/sessions/search", body=window, headers=outsider)["items"]

    read_back()
    docker("restart", lake)
    call = partial(request, candidate_url(lake))
    poll("TheLake readiness after restart", ready)
    read_back()
    print(
        "Authenticated OTLP, canonical HTTP events, suppression, workspace isolation and sessions passed after restart."
    )


def main(image):
    docker("pull", image, timeout=300)
    image_id = docker("image", "inspect", "--format", "{{.Id}}", image).stdout.strip()
    print(f"Testing {image} ({image_id})", flush=True)

    network = f"thelake-http-{uuid4().hex[:12]}"
    lake, postgres = f"{network}-lake", f"{network}-pg"
    password, secret, admin_key = (secrets.token_hex(24) for _ in range(3))
    with tempfile.TemporaryDirectory(prefix="thelake-http-") as tmp:
        config = Path(tmp) / "config.yaml"
        config.write_text(
            json.dumps(
                {
                    "server": {"port": 8080},
                    "query": {"max_connections": 2, "cache_dir": None},
                    "ingest": {"flush_interval_seconds": 0},
                    "maintenance": {"enabled": False, "metadata_enabled": False},
                    "ducklake": {
                        "metadata_path": f"host={postgres} dbname=ducklake user=ducklake password={password}",
                        "metadata_schema": "telemetry",
                        "data_path": "/app/warehouse/",
                        "extension_path": "/app/dist/ducklake.duckdb_extension",
                        "workspace_scope_mode": "shared",
                        "writer_pool_size": 1,
                    },
                    "session_summary": {"reducer_interval_ms": 100},
                }
            )
        )
        docker("network", "create", network)
        try:
            run_container(
                postgres,
                network,
                "postgres:17",
                {
                    "POSTGRES_USER": "ducklake",
                    "POSTGRES_DB": "ducklake",
                    "POSTGRES_PASSWORD": password,
                },
            )
            pg_ready = partial(
                docker,
                "exec",
                postgres,
                "pg_isready",
                "-h",
                "127.0.0.1",
                "-U",
                "ducklake",
                "-d",
                "ducklake",
                check=False,
                timeout=5,
            )
            poll("PostgreSQL readiness", lambda: pg_ready().returncode == 0)
            run_container(
                lake,
                network,
                image_id,
                {
                    "ASSERTION_HMAC_SECRET": secret,
                    "SOFTPROBE_ADMIN_API_KEY": admin_key,
                    "SOFTPROBE_GRPC_DISABLE": "1",
                },
                "-p",
                "127.0.0.1::8080",
                "-v",
                f"{config}:/app/config.yaml:ro",
            )
            verify(lake, secret, admin_key)
        except Exception:
            for container in (lake, postgres):
                logs = docker("logs", "--tail", "80", container, check=False)
                details = logs.stdout + logs.stderr
                for credential in (password, secret, admin_key):
                    details = details.replace(credential, "[redacted]")
                print(details, file=sys.stderr)
            raise
        finally:
            docker("rm", "-fv", lake, postgres, check=False)
            docker("network", "rm", network, check=False)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python3 scripts/test-candidate-http.py <image>")
    main(sys.argv[1])
