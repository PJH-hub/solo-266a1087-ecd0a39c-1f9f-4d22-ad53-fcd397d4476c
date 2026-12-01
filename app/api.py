"""FastAPI application: span ingestion, trace lookup, and status."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Query, Request, Response, status
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

from .config import Settings
from .models import SpanIn
from .probes import ProbeExistsError
from .sampler import TailSampler
from .storage import ArchiveStore


class BatchIn(BaseModel):
    spans: List[SpanIn] = Field(..., min_length=1, max_length=10_000)


class BatchOut(BaseModel):
    accepted: int
    duplicate: int
    expired: int
    evicted: int
    write_failed: int
    results: List[dict]


class ProbeIn(BaseModel):
    """Register a synthetic rollout probe.

    ``wait_ms`` is counted from the moment registration succeeds; the spans
    of the probe are reported through the normal ``/spans`` endpoint.
    """

    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    trace_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        validation_alias=AliasChoices("trace_id", "traceId"),
    )
    expected_services: List[str] = Field(
        ...,
        min_length=1,
        max_length=512,
        validation_alias=AliasChoices(
            "expected_services", "expectedServices"
        ),
    )
    wait_ms: int = Field(
        ...,
        ge=1,
        le=86_400_000,
        validation_alias=AliasChoices("wait_ms", "waitMs"),
    )


def _http_status(result: dict) -> int:
    if result.get("write_failed"):
        # The caller may re-report the segment within its window.
        return status.HTTP_503_SERVICE_UNAVAILABLE
    if result.get("expired") or result.get("evicted"):
        return status.HTTP_200_OK
    return status.HTTP_200_OK


def create_app(
    settings: Optional[Settings] = None,
    store: Optional[ArchiveStore] = None,
    sampler: Optional[TailSampler] = None,
    *,
    start_sweeper: bool = True,
) -> FastAPI:
    settings = settings or Settings.from_env()
    store = store or ArchiveStore(settings.db_path)
    sampler = sampler or TailSampler(store, settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if start_sweeper:
            sampler.start()
        try:
            yield
        finally:
            if start_sweeper:
                sampler.stop()
            store.close()

    app = FastAPI(
        title="trace-tail-sampler",
        version="1.0.0",
        description=(
            "Single-process tail sampling for gateway 5xx traces. "
            "Gateway and downstream spans may be reported in any order."
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.store = store
    app.state.sampler = sampler

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/stats")
    def stats() -> dict:
        return sampler.stats()

    @app.post("/spans", status_code=status.HTTP_200_OK)
    def ingest_span(span: SpanIn, response: Response) -> dict:
        result = sampler.ingest(span)
        response.status_code = _http_status(result)
        return result

    @app.post("/spans/batch", response_model=BatchOut)
    def ingest_batch(batch: BatchIn) -> BatchOut:
        results = [sampler.ingest(span) for span in batch.spans]
        return BatchOut(
            accepted=sum(1 for r in results if r["status"] == "accepted"),
            duplicate=sum(1 for r in results if r["status"] == "duplicate"),
            expired=sum(1 for r in results if r["status"] == "expired"),
            evicted=sum(1 for r in results if r["status"] == "evicted"),
            write_failed=sum(
                1 for r in results if r["status"] == "write_failed"
            ),
            results=results,
        )

    @app.get("/traces/{trace_id}")
    def get_trace(trace_id: str, request: Request) -> dict:
        trace = store.get_trace(trace_id)
        if trace is None:
            # Distinguish "still being collected" from "never seen".
            staged = sampler.staged_summary(trace_id)
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={
                    "message": "trace not archived",
                    "trace_id": trace_id,
                    "staged": staged,
                },
            )
        return trace

    @app.get("/traces")
    def recent_traces(limit: int = Query(default=50, ge=1, le=500)) -> dict:
        return {"traces": store.recent_traces(limit)}

    @app.post("/probes", status_code=status.HTTP_201_CREATED)
    def register_probe(body: ProbeIn) -> dict:
        """Register a rollout probe; the wait starts when this returns 201."""
        try:
            return sampler.probes.register(
                body.trace_id, body.expected_services, body.wait_ms
            )
        except ProbeExistsError:
            # A probe must not be retargeted: its window and evidence are
            # tied to one registration.  Use a fresh trace id per rollout.
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={
                    "message": "probe already registered for trace",
                    "trace_id": body.trace_id,
                },
            )

    @app.get("/probes")
    def list_probes() -> dict:
        return {"probes": sampler.probes.list()}

    @app.get("/probes/{probe_id}")
    def get_probe(probe_id: str) -> dict:
        probe = sampler.probes.get(probe_id)
        if probe is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"message": "probe not found", "probe_id": probe_id},
            )
        return probe

    return app
