"""Rollout probes: evidence windows, deadlines, failures, isolation."""

from __future__ import annotations

import threading

from app.models import SpanIn
from app.probes import ProbeRegistry
from app.sampler import TailSampler


def span(trace_id, span_id, start, *, service="gateway", parent=None, error=False):
    return SpanIn(
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id=parent,
        service=service,
        request_start_ms=start,
        error=error,
    )


def post_span(client, trace_id, span_id, start, *, service="gateway",
              parent=None, error=False, status_code=None):
    body = {
        "trace_id": trace_id,
        "span_id": span_id,
        "service": service,
        "request_start_ms": start,
        "error": error,
    }
    if parent is not None:
        body["parent_span_id"] = parent
    if status_code is not None:
        body["status_code"] = status_code
    return client.post("/spans", json=body)


# -- registration -----------------------------------------------------------
def test_register_returns_waiting_and_deadline_from_registration(client, clock):
    r = client.post(
        "/probes",
        json={
            "trace_id": "probe-1",
            "expected_services": ["gateway", "payment"],
            "wait_ms": 5_000,
        },
    )
    assert r.status_code == 201
    body = r.json()
    assert body["status"] == "waiting"
    assert body["passed"] is None
    assert body["missing_services"] is None
    assert body["deadline_ms"] == clock.now + 5_000
    assert body["registered_at_ms"] == clock.now
    assert body["qualifying_batches"] == 0


def test_duplicate_probe_for_same_trace_is_conflict(client):
    body = {"trace_id": "t", "expected_services": ["gw"], "wait_ms": 1_000}
    assert client.post("/probes", json=body).status_code == 201
    assert client.post("/probes", json=body).status_code == 409


def test_probe_validation(client):
    assert (
        client.post(
            "/probes",
            json={"trace_id": "t", "expected_services": ["gw"], "wait_ms": 0},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/probes",
            json={"trace_id": "t", "expected_services": [], "wait_ms": 100},
        ).status_code
        == 422
    )
    assert client.get("/probes/does-not-exist").status_code == 404


def test_expected_service_duplicates_are_collapsed(client):
    body = client.post(
        "/probes",
        json={
            "trace_id": "t",
            "expected_services": ["gw", "gw", "payment"],
            "wait_ms": 100,
        },
    ).json()
    assert body["expected_services"] == ["gw", "payment"]


# -- happy path -------------------------------------------------------------
def test_probe_passes_when_all_expected_services_land(client, clock):
    probe = client.post(
        "/probes",
        json={
            "trace_id": "t",
            "expected_services": ["gateway", "payment"],
            "wait_ms": 10_000,
        },
    ).json()
    start = clock.now - 100
    post_span(client, "t", "gw", start, service="gateway", error=True)
    post_span(client, "t", "pay", start + 1, service="payment", parent="gw")

    clock.advance(10_000)  # deadline reached exactly
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "passed"
    assert body["passed"] is True
    assert body["missing_services"] == []
    assert set(body["evidence_services"]) == {"gateway", "payment"}


def test_probe_fails_and_lists_only_missing_services(client, clock):
    probe = client.post(
        "/probes",
        json={
            "trace_id": "t",
            "expected_services": ["gateway", "payment", "ledger"],
            "wait_ms": 1_000,
        },
    ).json()
    start = clock.now - 100
    post_span(client, "t", "gw", start, service="gateway", error=True)

    clock.advance(1_000)
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "failed"
    assert body["passed"] is False
    assert body["missing_services"] == ["payment", "ledger"]
    assert body["evidence_services"] == ["gateway"]

    # The trace itself is still archived normally.
    assert client.get("/traces/t").json()["span_count"] == 1


def test_query_by_trace_id_also_works(client, clock):
    client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 10},
    )
    clock.advance(10)
    assert client.get("/probes/t").json()["status"] == "failed"


# -- waiting semantics ------------------------------------------------------
def test_query_stays_waiting_before_deadline_even_with_evidence(client, clock):
    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 5_000},
    ).json()
    post_span(client, "t", "gw", clock.now - 100, error=True)

    rep = client.get(f"/probes/{probe['probe_id']}").json()
    assert rep["status"] == "waiting"
    assert rep["passed"] is None
    assert rep["missing_services"] is None
    # Evidence is already recorded, it is just not a verdict yet.
    assert rep["evidence_services"] == ["gateway"]

    clock.advance(4_999)
    assert client.get(f"/probes/{probe['probe_id']}").json()["status"] == "waiting"


def test_other_traces_keep_staging_while_probe_waits(client, sampler, clock):
    client.post(
        "/probes",
        json={"trace_id": "probe", "expected_services": ["gw"], "wait_ms": 10_000},
    )
    start = clock.now - 100
    for i in range(5):
        r = post_span(client, "other", f"o-{i}", start + i)
        assert r.json()["status"] == "accepted"
    assert sampler.staged_summary("other")["staged_spans"] == 5
    assert sampler.stats()["probes"] == 1


# -- evidence window --------------------------------------------------------
def test_archive_before_registration_is_not_evidence(client, clock):
    """An archive written before registration must not satisfy the probe."""
    start = clock.now - 100
    post_span(client, "t", "gw", start, service="gateway", error=True)
    assert client.get("/traces/t").status_code == 200

    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 1_000},
    ).json()
    # A re-report inside the window is a duplicate: no new row is inserted,
    # so there is still no evidence.
    post_span(client, "t", "gw", start, service="gateway", error=True)
    clock.advance(1_000)
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "failed"
    assert body["missing_services"] == ["gateway"]
    assert body["qualifying_batches"] == 0


def test_report_before_registration_landing_in_later_batch_counts(client, clock):
    """Evidence is per batch: a batch that starts inside the window counts
    every new row it inserts, including earlier-reported staged spans."""
    start = clock.now - 100
    post_span(client, "t", "gw", start, service="gateway")  # staged, no error
    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 1_000},
    ).json()
    post_span(client, "t", "err", start + 1, service="downstream", error=True)

    clock.advance(1_000)
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "passed"
    assert body["qualifying_batches"] == 1


def test_write_starting_at_or_after_deadline_is_not_evidence(client, clock):
    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway", "payment"],
              "wait_ms": 1_000},
    ).json()
    start = clock.now - 100
    post_span(client, "t", "gw", start, service="gateway", error=True)
    clock.advance(1_000)

    # Exactly at the deadline the verdict is already frozen...
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "failed"
    assert body["missing_services"] == ["payment"]

    # ...and a late report is archived as usual, without changing it.
    late = post_span(client, "t", "pay", start + 1, service="payment",
                     parent="gw")
    assert late.json()["accepted"] is True
    assert late.json()["archived"] is True
    trace = client.get("/traces/t").json()
    assert {s["service"] for s in trace["spans"]} == {"gateway", "payment"}

    clock.advance(5_000)
    after = client.get(f"/probes/{probe['probe_id']}").json()
    assert after == body
    assert after["status"] == "failed"
    assert after["missing_services"] == ["payment"]


def test_late_report_to_previously_empty_probe_keeps_failure(client, clock):
    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 100},
    ).json()
    clock.advance(200)
    assert client.get(f"/probes/{probe['probe_id']}").json()["status"] == "failed"

    start = clock.now - 50
    post_span(client, "t", "gw", start, service="gateway", error=True)
    assert client.get("/traces/t").json()["span_count"] == 1
    assert client.get(f"/probes/{probe['probe_id']}").json()["status"] == "failed"


# -- failed writes ----------------------------------------------------------
def test_failed_write_is_not_evidence_and_retry_inside_window_can_pass(
    client, clock, sampler, monkeypatch
):
    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 1_000},
    ).json()

    real_write = sampler._store.write_trace
    state = {"fail": True}

    def flaky(*args, **kwargs):
        if state["fail"]:
            raise OSError("disk full")
        return real_write(*args, **kwargs)

    monkeypatch.setattr(sampler._store, "write_trace", flaky)
    start = clock.now - 100
    assert post_span(client, "t", "gw", start, error=True).status_code == 503
    assert client.get(f"/probes/{probe['probe_id']}").json()["status"] == "waiting"

    state["fail"] = False
    assert post_span(client, "t", "gw", start, error=True).status_code == 200

    clock.advance(1_000)
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "passed"
    assert body["evidence_services"] == ["gateway"]


def test_failed_write_alone_means_failed_probe(client, clock, sampler, monkeypatch):
    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 1_000},
    ).json()

    def boom(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(sampler._store, "write_trace", boom)
    post_span(client, "t", "gw", clock.now - 100, error=True)
    clock.advance(1_000)
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "failed"
    assert body["missing_services"] == ["gateway"]
    assert body["qualifying_batches"] == 1


# -- in-flight at the deadline ----------------------------------------------
def test_inflight_qualifying_write_keeps_probe_waiting_past_deadline(
    client, clock, sampler
):
    entered = threading.Event()
    release = threading.Event()
    real_write = sampler._store.write_trace

    def slow_write(*args, **kwargs):
        entered.set()
        assert release.wait(timeout=5)
        return real_write(*args, **kwargs)

    sampler._store.write_trace = slow_write
    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 500},
    ).json()

    writer = threading.Thread(
        target=post_span,
        args=(client, "t", "gw", clock.now - 100),
        kwargs={"error": True},
    )
    writer.start()
    assert entered.wait(timeout=5)

    clock.advance(500)  # deadline passes while the write is on disk
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "waiting"
    assert body["pending_batches"] == 1

    release.set()
    writer.join(timeout=5)
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "passed"
    assert body["missing_services"] == []


def test_inflight_write_failing_after_deadline_fails_probe(
    client, clock, sampler
):
    entered = threading.Event()
    release = threading.Event()

    def slow_fail(*args, **kwargs):
        entered.set()
        assert release.wait(timeout=5)
        raise OSError("disk full")

    sampler._store.write_trace = slow_fail
    probe = client.post(
        "/probes",
        json={"trace_id": "t", "expected_services": ["gateway"], "wait_ms": 500},
    ).json()

    writer = threading.Thread(
        target=post_span,
        args=(client, "t", "gw", clock.now - 100),
        kwargs={"error": True},
    )
    writer.start()
    assert entered.wait(timeout=5)
    clock.advance(500)
    assert client.get(f"/probes/{probe['probe_id']}").json()["status"] == "waiting"

    release.set()
    writer.join(timeout=5)
    body = client.get(f"/probes/{probe['probe_id']}").json()
    assert body["status"] == "failed"
    assert body["missing_services"] == ["gateway"]


# -- process scope ----------------------------------------------------------
def test_probes_do_not_survive_a_new_process(settings, store, clock):
    first = TailSampler(store, settings, clock=clock)
    reg = first.probes.register("t", ["gateway"], 100)
    clock.advance(100)
    assert first.probes.get(reg["probe_id"])["status"] == "failed"

    restarted = TailSampler(store, settings, clock=clock)
    assert restarted.probes.get(reg["probe_id"]) is None
    assert restarted.probes.list() == []


def test_probe_registry_direct_api(clock):
    registry = ProbeRegistry(clock)
    reg = registry.register("t", ["a", "b"], 1_000)
    token, started_at = registry.begin_write("t")
    assert token == reg["probe_id"]
    assert started_at == clock.now
    registry.write_finished(
        token, success=True, inserted_services=["a"]
    )
    clock.advance(1_000)
    body = registry.get(reg["probe_id"])
    assert body["status"] == "failed"
    assert body["missing_services"] == ["b"]


def test_registry_only_accepts_writes_begun_after_registration(clock):
    registry = ProbeRegistry(clock)
    # A write that begins before the probe exists is not evidence, even if
    # it is still in flight when the probe is registered.
    token_before, _ = registry.begin_write("t")
    assert token_before is None

    registry.register("t", ["a"], 1_000)
    token_after, _ = registry.begin_write("t")
    assert token_after is not None
    assert registry.begin_write("unregistered")[0] is None


def test_registry_write_before_deadline_is_ignored_after_deadline(clock):
    registry = ProbeRegistry(clock)
    reg = registry.register("t", ["a"], 100)
    clock.advance(100)
    token, _ = registry.begin_write("t")
    assert token is None
    assert registry.get(reg["probe_id"])["status"] == "failed"
