"""Core domain models for Koda."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field


def utc_now() -> datetime:
    """Return timezone-aware UTC timestamp."""
    return datetime.now(tz=UTC)


def new_id(prefix: str) -> str:
    """Generate an unguessable prefixed identifier."""
    return f"{prefix}_{uuid4().hex[:16]}"


class ToolScope(StrEnum):
    """Strict capability separation for connector tools."""

    READ = "read"
    PROPOSE_ONLY = "propose_only"
    EXECUTE_APPROVED = "exec_approved"


class RunStatus(StrEnum):
    """Lifecycle status of an async worker run."""

    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class ProposalStatus(StrEnum):
    """Human-in-the-Loop Action Proposal state machine."""

    PENDING = "PENDING"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    EXECUTED = "EXECUTED"
    FAILED = "FAILED"


class RiskLevel(StrEnum):
    """Risk classification shown to the human owner before approval."""

    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class FindingSeverity(StrEnum):
    """Severity of a deterministic observer finding."""

    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class CommandType(StrEnum):
    """Commands enqueued onto koda:commands."""

    CHAT_TURN = "chat.turn"
    FINDING_ENRICH = "finding.enrich"
    PROPOSAL_EXECUTE = "proposal.execute"


class EventType(StrEnum):
    """Canonical SSE / Redis Stream event types."""

    # Per-run events (koda:events:run:{run_id})
    RUN_STARTED = "run.started"
    STEP_STARTED = "step.started"
    TOOL_STARTED = "tool.started"
    TOOL_COMPLETED = "tool.completed"
    LLM_DELTA = "llm.delta"
    PROPOSAL_CREATED = "proposal.created"
    RUN_COMPLETED = "run.completed"
    RUN_FAILED = "run.failed"
    RUN_CANCELLED = "run.cancelled"
    STREAM_RECONNECT = "stream.reconnect"

    # Global cockpit events (koda:events:cockpit)
    AGENT_STATUS_CHANGED = "agent.status_changed"
    CLEANKODA_EVENT = "cleankoda.event"
    FLOWKODA_SNAPSHOT = "flowkoda.snapshot"
    OBSERVER_FINDING = "observer.finding"
    PROPOSAL_UPDATED = "proposal.updated"


TERMINAL_RUN_EVENTS: frozenset[EventType] = frozenset(
    {
        EventType.RUN_COMPLETED,
        EventType.RUN_FAILED,
        EventType.RUN_CANCELLED,
    }
)


class OwnerIdentity(BaseModel):
    """Authenticated human owner identity propagated for HITL decisions."""

    owner_id: str
    channel: str = "web_ui"
    via: str = "koda"


class SessionRecord(BaseModel):
    """Conversation session shared across Web-UI and Slack."""

    id: str = Field(default_factory=lambda: new_id("sess"))
    title: str = "New Session"
    channel: str = "web_ui"
    external_thread_id: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class MessageRecord(BaseModel):
    """Individual chat message persisted in the System of Record."""

    id: str = Field(default_factory=lambda: new_id("msg"))
    session_id: str
    run_id: str | None = None
    role: str  # "user" | "assistant" | "system"
    content: str
    tool_summaries: list[dict[str, Any]] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=utc_now)


class RunRecord(BaseModel):
    """Async execution run tracked in the System of Record."""

    id: str = Field(default_factory=lambda: new_id("run"))
    session_id: str | None = None
    command_type: CommandType
    status: RunStatus = RunStatus.QUEUED
    input_payload: dict[str, Any] = Field(default_factory=dict)
    output_text: str | None = None
    error: str | None = None
    checkpoints: list[dict[str, Any]] = Field(default_factory=list)
    idempotency_key: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class ProposalRecord(BaseModel):
    """Typed Human-in-the-Loop Action Proposal."""

    id: str = Field(default_factory=lambda: new_id("prop"))
    idempotency_key: str = ""
    status: ProposalStatus = ProposalStatus.PENDING
    source: str = "chat"  # "observer" | "chat"
    session_id: str | None = None
    finding_id: str | None = None
    target_agent: str
    action_type: str
    risk_level: RiskLevel = RiskLevel.MEDIUM
    title: str
    rationale: str
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
    expires_at: datetime = Field(default_factory=lambda: utc_now() + timedelta(hours=24))
    decided_by: str | None = None
    decided_via: str | None = None
    decided_at: datetime | None = None
    decision_comment: str | None = None
    execution_result: dict[str, Any] | None = None

    def model_post_init(self, __context: Any) -> None:
        if not self.idempotency_key:
            self.idempotency_key = f"koda:{self.id}"


class FindingRecord(BaseModel):
    """Deterministic observer finding persisted for deduplication and UI display."""

    id: str = Field(default_factory=lambda: new_id("find"))
    rule_id: str
    source_agent: str
    dedupe_key: str
    severity: FindingSeverity
    title: str
    details: dict[str, Any] = Field(default_factory=dict)
    summary: str | None = None
    acknowledged: bool = False
    created_at: datetime = Field(default_factory=utc_now)


class AgentHealth(BaseModel):
    """Connectivity and status summary for a downstream agent."""

    agent_id: str
    reachable: bool
    status: str  # "ok" | "degraded" | "offline"
    detail: str | None = None
    checked_at: datetime = Field(default_factory=utc_now)


class AgentSnapshot(BaseModel):
    """Sanitized operational snapshot for cockpit display and LLM context."""

    agent_id: str
    health: AgentHealth
    summary: dict[str, Any] = Field(default_factory=dict)
    updated_at: datetime = Field(default_factory=utc_now)


class AuditEntry(BaseModel):
    """Append-only audit trail entry."""

    id: str = Field(default_factory=lambda: new_id("aud"))
    actor: str
    channel: str
    action: str
    target: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)


class CommandEnvelope(BaseModel):
    """Envelope pushed onto koda:commands."""

    run_id: str
    command_type: CommandType
    session_id: str | None = None
    actor: OwnerIdentity | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    enqueued_at: datetime = Field(default_factory=utc_now)


class StreamEventEnvelope(BaseModel):
    """Envelope published to Redis Streams and serialized as SSE data."""

    event: EventType
    run_id: str | None = None
    data: dict[str, Any] = Field(default_factory=dict)
    ts: datetime = Field(default_factory=utc_now)


class OverviewResponse(BaseModel):
    """Aggregated SoR-backed snapshot served by GET /api/v1/overview."""

    agents: dict[str, AgentSnapshot] = Field(default_factory=dict)
    pending_proposals_count: int = 0
    recent_findings_count: int = 0
    generated_at: datetime = Field(default_factory=utc_now)
