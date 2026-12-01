#!/usr/bin/env python3
"""End-to-end demo of rollout probes against a running tail sampler.

Uses only the standard library so it can run on the host or inside the
container:

    docker compose up --build -d
    python3 scripts/probe_demo.py [base_url]

Two scenarios:

1. every expected service reports before the deadline  -> probe passes;
2. one service reports late (after the deadline)        -> probe stays failed
   while the late span is still archived normally.

The script exits non-zero if any observation differs from the expected
probe semantics.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
import uuid

BASE = sys.argv[1].rstrip("/") if len(sys.argv) > 1 else "http://localhost:8000"
WAIT_MS = 1_500


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"{}")


def now_ms() -> int:
    return int(time.time() * 1000)


def wait_healthy(timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            status, _ = call("GET", "/healthz")
            if status == 200:
                return
        except OSError:
            pass
        time.sleep(0.25)
    raise SystemExit(f"service at {BASE} did not become healthy")


def report(trace_id: str, span_id: str, service: str, *, error: bool = False) -> dict:
    status, body = call(
        "POST",
        "/spans",
        {
            "trace_id": trace_id,
            "span_id": span_id,
            "service": service,
            "request_start_ms": now_ms(),
            "status_code": 502 if error else 200,
        },
    )
    assert status == 200, (status, body)
    return body


def wait_for_verdict(trace_id: str, timeout_s: float = 20.0) -> dict:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        status, body = call("GET", f"/probes/{trace_id}")
        assert status == 200, (status, body)
        if body["status"] != "waiting":
            return body
        time.sleep(0.05)
    raise SystemExit(f"probe for {trace_id} never left waiting state")


def show(label: str, body: dict) -> None:
    print(f"  {label}: {json.dumps(body, ensure_ascii=False, sort_keys=True)}")


def scenario_pass() -> None:
    print("\n[1] all expected services report inside the window -> pass")
    trace_id = f"probe-demo-pass-{uuid.uuid4().hex[:8]}"
    status, probe = call(
        "POST",
        "/probes",
        {
            "trace_id": trace_id,
            "expected_services": ["gateway", "payment"],
            "wait_ms": WAIT_MS,
        },
    )
    assert status == 201, (status, probe)
    show("registered", probe)

    show("gateway report", report(trace_id, "gw-1", "gateway", error=True))
    show("payment report", report(trace_id, "pay-1", "payment"))
    show("query before deadline", call("GET", f"/probes/{trace_id}")[1])

    verdict = wait_for_verdict(trace_id)
    show("verdict", verdict)
    assert verdict["status"] == "passed", verdict
    assert verdict["missing_services"] == [], verdict
    assert set(verdict["evidence_services"]) == {"gateway", "payment"}, verdict
    print("  OK: probe passed with evidence from both services")


def scenario_late() -> None:
    print("\n[2] a service is only reported after the deadline -> fail, late span archived")
    trace_id = f"probe-demo-late-{uuid.uuid4().hex[:8]}"
    status, probe = call(
        "POST",
        "/probes",
        {
            "trace_id": trace_id,
            "expected_services": ["gateway", "payment", "ledger"],
            "wait_ms": WAIT_MS,
        },
    )
    assert status == 201, (status, probe)
    show("registered", probe)

    show("gateway report", report(trace_id, "gw-1", "gateway", error=True))
    show("query before deadline", call("GET", f"/probes/{trace_id}")[1])

    verdict = wait_for_verdict(trace_id)
    show("verdict", verdict)
    assert verdict["status"] == "failed", verdict
    assert verdict["missing_services"] == ["payment", "ledger"], verdict
    assert verdict["evidence_services"] == ["gateway"], verdict

    print("  reporting payment after the deadline; it must still be archived")
    show("late payment report", report(trace_id, "pay-late", "payment"))
    status, trace = call("GET", f"/traces/{trace_id}")
    assert status == 200, (status, trace)
    services = sorted({s["service"] for s in trace["spans"]})
    print(f"  archived services: {services}")
    assert services == ["gateway", "payment"], trace

    after = call("GET", f"/probes/{trace_id}")[1]
    show("verdict after late report", after)
    assert after == verdict, (after, verdict)
    print("  OK: late span archived, frozen probe verdict unchanged")


def main() -> None:
    wait_healthy()
    print(f"demo against {BASE}")
    scenario_pass()
    scenario_late()
    print("\nall probe demo checks passed")


if __name__ == "__main__":
    main()
