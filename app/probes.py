"""In-process rollout probes ("did every service actually land in the archive?").

An on-call engineer registers a fresh trace id, the services that synthetic
5xx request is expected to touch, and a wait window.  The spans themselves are
reported through the normal ingestion endpoint, so the probe observes the real
tail-sampling path rather than a parallel one.

Evidence rules
--------------
* Only archive writes that *start* after registration and strictly before the
  deadline belong to the probe.  A batch that started before registration, or
  at/after the deadline, is archived normally but never influences the probe.
  Sequence tickets settle the boundary when both events fall in one
  millisecond.
* A service has evidence only when a qualifying batch commits successfully and
  the database reports that at least one of that service's spans was genuinely
  inserted (an ``INSERT OR IGNORE`` no-op does not count).
* A qualifying write still in flight at the deadline keeps the probe
  ``waiting``; its eventual committed result may still become evidence.
* Once the deadline has passed and no qualifying write is in flight, the
  missing-service list is frozen.  Later late reports are archived as usual
  but cannot change the verdict.

Probes deliberately live only in this process: a restart forgets them.
"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


class ProbeExistsError(Exception):
    """A probe is already registered for this trace id."""


@dataclass
class Probe:
    probe_id: str
    trace_id: str
    expected_services: Tuple[str, ...]
    registered_at_ms: int
    registered_seq: int
    deadline_ms: int
    evidence_services: set = field(default_factory=set)
    qualifying_batches: int = 0
    pending_batches: int = 0
    concluded: bool = False
    concluded_at_ms: Optional[int] = None
    missing_services: Optional[List[str]] = None

    def snapshot(self) -> dict:
        if self.concluded:
            missing = list(self.missing_services or [])
            status = "passed" if not missing else "failed"
        else:
            missing = None
            status = "waiting"
        return {
            "probe_id": self.probe_id,
            "trace_id": self.trace_id,
            "expected_services": list(self.expected_services),
            "registered_at_ms": self.registered_at_ms,
            "deadline_ms": self.deadline_ms,
            "status": status,
            # ``None`` while waiting; empty list means pass.
            "passed": None if missing is None else not missing,
            "missing_services": missing,
            "evidence_services": [
                s for s in self.expected_services if s in self.evidence_services
            ],
            "qualifying_batches": self.qualifying_batches,
            "pending_batches": self.pending_batches,
            "concluded_at_ms": self.concluded_at_ms,
        }


class ProbeRegistry:
    """Thread-safe, process-local probe bookkeeping."""

    def __init__(self, clock: Callable[[], int] = _now_ms) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._by_id: Dict[str, Probe] = {}
        self._by_trace: Dict[str, Probe] = {}
        self._seq = 0

    # -- write lifecycle -----------------------------------------------------
    def begin_write(self, trace_id: str) -> Tuple[Optional[str], int]:
        """Mark the start of one archive write; return its probe token and
        timestamp.

        The timestamp is read *inside* the registry lock together with the
        registration check, so registration and write starts are strictly
        ordered even when they land in the same millisecond (a sequence
        ticket breaks the tie).  ``None`` means the batch does not belong to
        any probe: no probe, a deadline already reached, or a start that
        precedes or coincides with registration.
        """
        with self._lock:
            now = self._clock()
            self._seq += 1
            seq = self._seq
            probe = self._by_trace.get(trace_id)
            if probe is None or probe.concluded:
                return None, now
            if now >= probe.deadline_ms:
                return None, now
            if (now, seq) <= (probe.registered_at_ms, probe.registered_seq):
                return None, now
            probe.pending_batches += 1
            probe.qualifying_batches += 1
            return probe.probe_id, now

    # -- registration --------------------------------------------------------
    def register(
        self,
        trace_id: str,
        expected_services: Iterable[str],
        wait_ms: int,
    ) -> dict:
        """Register a probe; the wait window starts when this returns."""
        # Keep the caller's order but drop duplicates (and blanks): the same
        # service twice is still one piece of evidence.
        services = tuple(
            dict.fromkeys(s.strip() for s in expected_services if s.strip())
        )
        if not services:
            raise ValueError("expected_services must contain at least one name")
        with self._lock:
            if trace_id in self._by_trace:
                raise ProbeExistsError(trace_id)
            # Read the clock under the lock: registration is "successful" when
            # it is published here, and the wait window must start then.
            now = self._clock()
            self._seq += 1
            probe = Probe(
                probe_id=uuid.uuid4().hex,
                trace_id=trace_id,
                expected_services=services,
                registered_at_ms=now,
                registered_seq=self._seq,
                deadline_ms=now + wait_ms,
            )
            self._by_id[probe.probe_id] = probe
            self._by_trace[trace_id] = probe
            return probe.snapshot()

    def write_finished(
        self,
        token: Optional[str],
        *,
        success: bool,
        inserted_services: Sequence[str] = (),
    ) -> None:
        if token is None:
            return
        with self._lock:
            probe = self._by_id.get(token)
            if probe is None:
                return
            if probe.pending_batches > 0:
                probe.pending_batches -= 1
            if success:
                probe.evidence_services.update(inserted_services)
            self._finalize_locked(probe, self._clock())

    # -- reads ---------------------------------------------------------------
    def get(self, probe_or_trace_id: str) -> Optional[dict]:
        with self._lock:
            probe = self._by_id.get(probe_or_trace_id)
            if probe is None:
                probe = self._by_trace.get(probe_or_trace_id)
            if probe is None:
                return None
            self._finalize_locked(probe, self._clock())
            return probe.snapshot()

    def list(self) -> List[dict]:
        with self._lock:
            now = self._clock()
            for probe in self._by_id.values():
                self._finalize_locked(probe, now)
            return [p.snapshot() for p in self._by_id.values()]

    def count(self) -> int:
        with self._lock:
            return len(self._by_id)

    # -- internals -----------------------------------------------------------
    def _finalize_locked(self, probe: Probe, now: int) -> None:
        if probe.concluded:
            return
        if now < probe.deadline_ms or probe.pending_batches > 0:
            # Still inside the wait window, or a qualifying write has not
            # ended yet; the verdict must not be frozen prematurely.
            return
        probe.concluded = True
        probe.concluded_at_ms = now
        probe.missing_services = [
            service
            for service in probe.expected_services
            if service not in probe.evidence_services
        ]
