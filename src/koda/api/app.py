"""Stateless FastAPI API & Resumable SSE Bridge (`koda-api`)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from koda.api.auth import require_owner
from koda.config import KodaSettings
from koda.domain.models import (
    TERMINAL_RUN_EVENTS,
    AuditEntry,
    CommandEnvelope,
    CommandType,
    EventType,
    FindingRecord,
    MessageRecord,
    OverviewResponse,
    OwnerIdentity,
    ProposalRecord,
    ProposalStatus,
    RunRecord,
    RunStatus,
    SessionRecord,
    StreamEventEnvelope,
)
from koda.storage.repository import KodaRepository
from koda.streams.broker import RedisStreamBroker, StreamBroker
from koda.streams.keys import (
    COCKPIT_EVENTS_MAXLEN,
    COCKPIT_EVENTS_STREAM,
    COMMANDS_MAXLEN,
    COMMANDS_STREAM,
    run_control_key,
    run_events_stream,
    validate_stream_id,
)

OwnerDep = Annotated[OwnerIdentity, Depends(require_owner)]


class CreateSessionRequest(BaseModel):
    title: str = Field(default="New Session", max_length=120)


class SendMessageRequest(BaseModel):
    content: str = Field(min_length=1, max_length=16_000)


class AcceptedRunResponse(BaseModel):
    run_id: str
    session_id: str | None = None
    status: str
    stream_url: str


class ProposalDecisionRequest(BaseModel):
    comment: str | None = Field(default=None, max_length=1000)
    reason: str | None = Field(default=None, max_length=1000)


class BriefingRequest(BaseModel):
    session_id: str | None = None
    focus: str | None = Field(default=None, max_length=500)


def _format_sse(event_id: str, event_name: str, data_json: str) -> str:
    return f"id: {event_id}\nevent: {event_name}\ndata: {data_json}\n\n"


def _sse_headers() -> dict[str, str]:
    return {
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    }


def create_app(
    *,
    settings: KodaSettings | None = None,
    repo: KodaRepository | None = None,
    broker: StreamBroker | None = None,
    web_dist_dir: Path | None = None,
) -> FastAPI:
    """Create a completely stateless FastAPI API & SSE Bridge instance."""
    cfg = settings or KodaSettings()
    owns_repo = repo is None
    owns_broker = broker is None
    storage = repo or KodaRepository(cfg.db_path)
    stream_broker: StreamBroker = broker or RedisStreamBroker(cfg.redis_url)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if owns_repo:
            await storage.initialize()
        yield
        if owns_broker:
            await stream_broker.close()
        if owns_repo:
            await storage.close()

    app = FastAPI(title="Koda Control Plane API", version="0.1.0", lifespan=lifespan)
    app.state.settings = cfg
    app.state.repo = storage
    app.state.broker = stream_broker

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "Last-Event-ID", "Idempotency-Key"],
        expose_headers=["Last-Event-ID"],
    )

    @app.get("/api/v1/health")
    async def health() -> dict[str, Any]:
        db_ok = await storage.ping()
        redis_ok = await stream_broker.ping()
        snapshots = await storage.list_agent_snapshots() if db_ok else {}
        agents = {
            agent_id: snap.health.model_dump(mode="json") for agent_id, snap in snapshots.items()
        }
        overall = "ok" if (db_ok and redis_ok) else "degraded"
        return {
            "status": overall,
            "db": "ok" if db_ok else "offline",
            "redis": "ok" if redis_ok else "offline",
            "agents": agents,
        }

    @app.get("/api/v1/overview", response_model=OverviewResponse)
    async def overview(_owner: OwnerDep) -> OverviewResponse:
        snapshots = await storage.list_agent_snapshots()
        pending = await storage.list_proposals(status=ProposalStatus.PENDING)
        findings = await storage.list_findings(limit=50, acknowledged=False)
        return OverviewResponse(
            agents=snapshots,
            pending_proposals_count=len(pending),
            recent_findings_count=len(findings),
        )

    @app.get("/api/v1/events")
    async def cockpit_events(
        request: Request,
        _owner: OwnerDep,
        last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
        max_events: Annotated[int | None, Query(ge=1, le=500)] = None,
    ) -> StreamingResponse:
        if last_event_id is None:
            cursor = "$"
        else:
            try:
                cursor = validate_stream_id(last_event_id, allow_special=True)
            except ValueError as exc:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=str(exc),
                ) from exc

        block_ms = max(50, int(cfg.sse_keepalive_seconds * 1000))

        async def _stream() -> AsyncIterator[str]:
            nonlocal cursor
            emitted = 0
            while True:
                if await request.is_disconnected():
                    break
                try:
                    entries = await stream_broker.xread(
                        COCKPIT_EVENTS_STREAM,
                        cursor,
                        block_ms=block_ms,
                        count=50,
                    )
                except Exception:
                    yield _format_sse(
                        cursor if cursor != "$" else "0-0",
                        EventType.STREAM_RECONNECT.value,
                        '{"reason":"broker_disconnected"}',
                    )
                    return
                if not entries:
                    yield ": keepalive\n\n"
                    continue
                for entry in entries:
                    cursor = entry.id
                    event_name = entry.fields.get("event", "message")
                    payload = entry.fields.get("payload", "{}")
                    yield _format_sse(entry.id, event_name, payload)
                    emitted += 1
                    if max_events is not None and emitted >= max_events:
                        return

        return StreamingResponse(
            _stream(),
            media_type="text/event-stream",
            headers=_sse_headers(),
        )

    @app.get("/api/v1/sessions", response_model=list[SessionRecord])
    async def list_sessions(_owner: OwnerDep) -> list[SessionRecord]:
        return await storage.list_sessions()

    @app.post(
        "/api/v1/sessions",
        response_model=SessionRecord,
        status_code=status.HTTP_201_CREATED,
    )
    async def create_session(
        body: CreateSessionRequest,
        owner: OwnerDep,
    ) -> SessionRecord:
        session = SessionRecord(title=body.title, channel=owner.channel)
        return await storage.create_session(session)

    @app.get("/api/v1/sessions/{session_id}/messages", response_model=list[MessageRecord])
    async def list_messages(
        session_id: str,
        _owner: OwnerDep,
    ) -> list[MessageRecord]:
        session = await storage.get_session(session_id)
        if session is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Session not found")
        return await storage.list_messages(session_id)

    @app.post(
        "/api/v1/sessions/{session_id}/messages",
        response_model=AcceptedRunResponse,
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def send_message(
        session_id: str,
        body: SendMessageRequest,
        owner: OwnerDep,
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ) -> AcceptedRunResponse:
        session = await storage.get_session(session_id)
        if session is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Session not found")

        if idempotency_key:
            existing = await storage.get_run_by_idempotency_key(idempotency_key)
            if existing is not None:
                return AcceptedRunResponse(
                    run_id=existing.id,
                    session_id=existing.session_id,
                    status=existing.status.value,
                    stream_url=f"/api/v1/runs/{existing.id}/events",
                )

        queue_depth = await stream_broker.xlen(COMMANDS_STREAM)
        if queue_depth >= cfg.max_queue_depth:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=f"Command queue backpressure limit reached ({queue_depth})",
            )

        run = RunRecord(
            session_id=session_id,
            command_type=CommandType.CHAT_TURN,
            status=RunStatus.QUEUED,
            input_payload={"content": body.content},
            idempotency_key=idempotency_key,
        )
        await storage.create_run(run)
        await storage.add_message(
            MessageRecord(
                session_id=session_id,
                run_id=run.id,
                role="user",
                content=body.content,
            )
        )
        cmd = CommandEnvelope(
            run_id=run.id,
            command_type=CommandType.CHAT_TURN,
            session_id=session_id,
            actor=owner,
            payload={"session_id": session_id, "content": body.content},
        )
        await stream_broker.xadd(
            COMMANDS_STREAM,
            {"run_id": run.id, "payload": cmd.model_dump_json()},
            maxlen=COMMANDS_MAXLEN,
        )
        await storage.append_audit(
            AuditEntry(
                actor=owner.owner_id,
                channel=owner.channel,
                action="chat.enqueued",
                target=run.id,
                metadata={"session_id": session_id},
            )
        )
        return AcceptedRunResponse(
            run_id=run.id,
            session_id=session_id,
            status=run.status.value,
            stream_url=f"/api/v1/runs/{run.id}/events",
        )

    @app.get("/api/v1/runs/{run_id}", response_model=RunRecord)
    async def get_run(
        run_id: str,
        _owner: OwnerDep,
    ) -> RunRecord:
        run = await storage.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
        return run

    @app.get("/api/v1/runs/{run_id}/events")
    async def run_events(
        run_id: str,
        request: Request,
        _owner: OwnerDep,
        last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    ) -> StreamingResponse:
        run = await storage.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")

        if last_event_id is None:
            cursor = "0-0"
        else:
            try:
                cursor = validate_stream_id(last_event_id, allow_special=True)
            except ValueError as exc:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=str(exc),
                ) from exc

        stream_key = run_events_stream(run_id)
        block_ms = max(50, int(cfg.sse_keepalive_seconds * 1000))

        async def _stream() -> AsyncIterator[str]:
            nonlocal cursor
            # Handle expired Redis stream gracefully by checking terminal SoR status
            if await stream_broker.xlen(stream_key) == 0 and run.status in {
                RunStatus.COMPLETED,
                RunStatus.FAILED,
                RunStatus.CANCELLED,
            }:
                terminal_map = {
                    RunStatus.COMPLETED: EventType.RUN_COMPLETED,
                    RunStatus.FAILED: EventType.RUN_FAILED,
                    RunStatus.CANCELLED: EventType.RUN_CANCELLED,
                }
                ev = terminal_map[run.status]
                env = StreamEventEnvelope(
                    event=ev,
                    run_id=run.id,
                    data={
                        "run_id": run.id,
                        "status": run.status.value.lower(),
                        "fallback": True,
                        "result_url": f"/api/v1/runs/{run.id}",
                    },
                )
                yield _format_sse("0-0", ev.value, env.model_dump_json())
                return

            while True:
                if await request.is_disconnected():
                    break
                try:
                    entries = await stream_broker.xread(
                        stream_key,
                        cursor,
                        block_ms=block_ms,
                        count=50,
                    )
                except Exception:
                    yield _format_sse(
                        cursor if cursor != "$" else "0-0",
                        EventType.STREAM_RECONNECT.value,
                        '{"reason":"broker_disconnected"}',
                    )
                    return
                if not entries:
                    yield ": keepalive\n\n"
                    continue
                for entry in entries:
                    cursor = entry.id
                    event_name = entry.fields.get("event", "message")
                    payload = entry.fields.get("payload", "{}")
                    yield _format_sse(entry.id, event_name, payload)
                    if event_name in {e.value for e in TERMINAL_RUN_EVENTS}:
                        return

        return StreamingResponse(
            _stream(),
            media_type="text/event-stream",
            headers=_sse_headers(),
        )

    @app.post("/api/v1/runs/{run_id}/cancel")
    async def cancel_run(
        run_id: str,
        owner: OwnerDep,
    ) -> dict[str, str]:
        run = await storage.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
        await stream_broker.set_control(
            run_control_key(run_id),
            "CANCEL",
            ttl_seconds=cfg.run_stream_ttl_seconds,
        )
        await storage.append_audit(
            AuditEntry(
                actor=owner.owner_id,
                channel=owner.channel,
                action="run.cancel_requested",
                target=run_id,
            )
        )
        return {"run_id": run_id, "status": "cancel_requested"}

    @app.get("/api/v1/proposals", response_model=list[ProposalRecord])
    async def list_proposals(
        _owner: OwnerDep,
        status_filter: Annotated[ProposalStatus | None, Query(alias="status")] = None,
    ) -> list[ProposalRecord]:
        await storage.expire_stale_proposals()
        return await storage.list_proposals(status=status_filter)

    @app.get("/api/v1/proposals/{proposal_id}", response_model=ProposalRecord)
    async def get_proposal(
        proposal_id: str,
        _owner: OwnerDep,
    ) -> ProposalRecord:
        await storage.expire_stale_proposals()
        proposal = await storage.get_proposal(proposal_id)
        if proposal is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Proposal not found")
        return proposal

    @app.post(
        "/api/v1/proposals/{proposal_id}/approve",
        response_model=AcceptedRunResponse,
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def approve_proposal(
        proposal_id: str,
        body: ProposalDecisionRequest,
        owner: OwnerDep,
    ) -> AcceptedRunResponse:
        existing = await storage.get_proposal(proposal_id)
        if existing is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Proposal not found")

        approved = await storage.approve_proposal(
            proposal_id,
            owner,
            comment=body.comment,
        )
        if approved is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Proposal is no longer pending or has expired",
            )

        run = RunRecord(
            session_id=approved.session_id,
            command_type=CommandType.PROPOSAL_EXECUTE,
            status=RunStatus.QUEUED,
            input_payload={"proposal_id": approved.id},
            idempotency_key=f"exec:{approved.idempotency_key}",
        )
        await storage.create_run(run)

        env = StreamEventEnvelope(
            event=EventType.PROPOSAL_UPDATED,
            data=approved.model_dump(mode="json"),
        )
        await stream_broker.xadd(
            COCKPIT_EVENTS_STREAM,
            {"event": env.event.value, "payload": env.model_dump_json()},
            maxlen=COCKPIT_EVENTS_MAXLEN,
        )

        cmd = CommandEnvelope(
            run_id=run.id,
            command_type=CommandType.PROPOSAL_EXECUTE,
            session_id=approved.session_id,
            actor=owner,
            payload={"proposal_id": approved.id},
        )
        await stream_broker.xadd(
            COMMANDS_STREAM,
            {"run_id": run.id, "payload": cmd.model_dump_json()},
            maxlen=COMMANDS_MAXLEN,
        )
        await storage.append_audit(
            AuditEntry(
                actor=owner.owner_id,
                channel=owner.channel,
                action="proposal.approved",
                target=approved.id,
                metadata={"run_id": run.id, "comment": body.comment},
            )
        )
        return AcceptedRunResponse(
            run_id=run.id,
            session_id=approved.session_id,
            status=run.status.value,
            stream_url=f"/api/v1/runs/{run.id}/events",
        )

    @app.post("/api/v1/proposals/{proposal_id}/reject", response_model=ProposalRecord)
    async def reject_proposal(
        proposal_id: str,
        body: ProposalDecisionRequest,
        owner: OwnerDep,
    ) -> ProposalRecord:
        existing = await storage.get_proposal(proposal_id)
        if existing is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Proposal not found")

        rejected = await storage.reject_proposal(
            proposal_id,
            owner,
            reason=body.reason or body.comment,
        )
        if rejected is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Proposal is no longer pending or has expired",
            )

        env = StreamEventEnvelope(
            event=EventType.PROPOSAL_UPDATED,
            data=rejected.model_dump(mode="json"),
        )
        await stream_broker.xadd(
            COCKPIT_EVENTS_STREAM,
            {"event": env.event.value, "payload": env.model_dump_json()},
            maxlen=COCKPIT_EVENTS_MAXLEN,
        )
        await storage.append_audit(
            AuditEntry(
                actor=owner.owner_id,
                channel=owner.channel,
                action="proposal.rejected",
                target=rejected.id,
                metadata={"reason": body.reason or body.comment},
            )
        )
        return rejected

    @app.get("/api/v1/findings", response_model=list[FindingRecord])
    async def list_findings(
        _owner: OwnerDep,
        acknowledged: Annotated[bool | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> list[FindingRecord]:
        return await storage.list_findings(limit=limit, acknowledged=acknowledged)

    @app.post("/api/v1/findings/{finding_id}/ack", response_model=FindingRecord)
    async def acknowledge_finding(
        finding_id: str,
        owner: OwnerDep,
    ) -> FindingRecord:
        updated = await storage.acknowledge_finding(finding_id)
        if updated is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Finding not found")
        env = StreamEventEnvelope(
            event=EventType.OBSERVER_FINDING,
            data=updated.model_dump(mode="json"),
        )
        await stream_broker.xadd(
            COCKPIT_EVENTS_STREAM,
            {"event": env.event.value, "payload": env.model_dump_json()},
            maxlen=COCKPIT_EVENTS_MAXLEN,
        )
        await storage.append_audit(
            AuditEntry(
                actor=owner.owner_id,
                channel=owner.channel,
                action="finding.acknowledged",
                target=updated.id,
            )
        )
        return updated

    @app.post(
        "/api/v1/briefings",
        response_model=AcceptedRunResponse,
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def create_briefing(
        body: BriefingRequest,
        owner: OwnerDep,
    ) -> AcceptedRunResponse:
        queue_depth = await stream_broker.xlen(COMMANDS_STREAM)
        if queue_depth >= cfg.max_queue_depth:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=f"Command queue backpressure limit reached ({queue_depth})",
            )

        if body.session_id:
            session = await storage.get_session(body.session_id)
            if session is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Session not found",
                )
        else:
            session = await storage.create_session(
                SessionRecord(title="Control Plane Briefing", channel=owner.channel)
            )

        focus_suffix = f" Focus specifically on: {body.focus.strip()}." if body.focus else ""
        prompt_text = (
            "Generate a concise operational Control Plane briefing covering: "
            "(1) FlowKoda active workflows, pending HITL approvals, and audit-chain integrity; "
            "(2) CleanKoda health, active/recent coding tasks, Warm Pool, and policy denials; "
            "(3) recommended actions for the owner (never execute mutations directly)."
            f"{focus_suffix}"
        )

        run = RunRecord(
            session_id=session.id,
            command_type=CommandType.CHAT_TURN,
            status=RunStatus.QUEUED,
            input_payload={"content": prompt_text, "briefing": True},
        )
        await storage.create_run(run)
        await storage.add_message(
            MessageRecord(
                session_id=session.id,
                run_id=run.id,
                role="user",
                content=prompt_text,
            )
        )
        cmd = CommandEnvelope(
            run_id=run.id,
            command_type=CommandType.CHAT_TURN,
            session_id=session.id,
            actor=owner,
            payload={"session_id": session.id, "content": prompt_text},
        )
        await stream_broker.xadd(
            COMMANDS_STREAM,
            {"run_id": run.id, "payload": cmd.model_dump_json()},
            maxlen=COMMANDS_MAXLEN,
        )
        await storage.append_audit(
            AuditEntry(
                actor=owner.owner_id,
                channel=owner.channel,
                action="briefing.enqueued",
                target=run.id,
                metadata={"session_id": session.id},
            )
        )
        return AcceptedRunResponse(
            run_id=run.id,
            session_id=session.id,
            status=run.status.value,
            stream_url=f"/api/v1/runs/{run.id}/events",
        )

    # Optional static Web-UI SPA mount when built (`web/dist`)
    dist_path = web_dist_dir or (Path(__file__).resolve().parents[3] / "web" / "dist")
    if dist_path.is_dir():
        assets_dir = dist_path / "assets"
        if assets_dir.is_dir():
            app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="web-assets")

        index_html = dist_path / "index.html"
        if index_html.is_file():

            @app.get("/", include_in_schema=False)
            async def serve_spa_root() -> FileResponse:
                return FileResponse(index_html)

    return app
