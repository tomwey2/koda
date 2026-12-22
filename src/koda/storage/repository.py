"""Async relational System of Record (SQLite via aiosqlite)."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import aiosqlite

from koda.domain.models import (
    AgentSnapshot,
    AuditEntry,
    CommandType,
    FindingRecord,
    FindingSeverity,
    MessageRecord,
    OwnerIdentity,
    ProposalRecord,
    ProposalStatus,
    RiskLevel,
    RunRecord,
    RunStatus,
    SessionRecord,
    utc_now,
)

_SECRET_KEY_MARKERS = ("token", "secret", "password", "api_key", "authorization", "cookie")


def redact_secrets(data: Any) -> Any:
    """Recursively redact sensitive keys before persisting to logs or audit tables."""
    if isinstance(data, dict):
        redacted: dict[str, Any] = {}
        for k, v in data.items():
            key_lower = str(k).lower()
            if any(marker in key_lower for marker in _SECRET_KEY_MARKERS):
                redacted[str(k)] = "[REDACTED]"
            else:
                redacted[str(k)] = redact_secrets(v)
        return redacted
    if isinstance(data, list):
        return [redact_secrets(item) for item in data]
    return data


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    channel TEXT NOT NULL,
    external_thread_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    run_id TEXT,
    role TEXT NOT NULL,
    content TEXT NOT NULL,
    tool_summaries_json TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL,
    FOREIGN KEY (session_id) REFERENCES sessions(id)
);

CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    session_id TEXT,
    command_type TEXT NOT NULL,
    status TEXT NOT NULL,
    input_payload_json TEXT NOT NULL DEFAULT '{}',
    output_text TEXT,
    error TEXT,
    checkpoints_json TEXT NOT NULL DEFAULT '[]',
    idempotency_key TEXT UNIQUE,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS proposals (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL,
    source TEXT NOT NULL,
    session_id TEXT,
    finding_id TEXT,
    target_agent TEXT NOT NULL,
    action_type TEXT NOT NULL,
    risk_level TEXT NOT NULL,
    title TEXT NOT NULL,
    rationale TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    decided_by TEXT,
    decided_via TEXT,
    decided_at TEXT,
    decision_comment TEXT,
    execution_result_json TEXT
);

CREATE TABLE IF NOT EXISTS stream_cursors (
    source TEXT PRIMARY KEY,
    cursor TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS findings (
    id TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    source_agent TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    severity TEXT NOT NULL,
    title TEXT NOT NULL,
    details_json TEXT NOT NULL DEFAULT '{}',
    summary TEXT,
    acknowledged INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS agent_snapshots (
    agent_id TEXT PRIMARY KEY,
    snapshot_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_log (
    id TEXT PRIMARY KEY,
    actor TEXT NOT NULL,
    channel TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);
"""


class KodaRepository:
    """Persistent System of Record backed by SQLite (aiosqlite)."""

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    async def initialize(self) -> None:
        """Open SQLite connection with WAL + busy_timeout for multi-process access."""
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(self._db_path, timeout=15.0)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute("PRAGMA synchronous=NORMAL;")
        await self._conn.execute("PRAGMA busy_timeout=15000;")
        await self._conn.execute("PRAGMA foreign_keys=ON;")
        await self._conn.executescript(_SCHEMA_SQL)
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    def _require_conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("KodaRepository is not initialized")
        return self._conn

    async def ping(self) -> bool:
        try:
            conn = self._require_conn()
            async with conn.execute("SELECT 1") as cur:
                row = await cur.fetchone()
                return row is not None
        except Exception:
            return False

    # --- Sessions & Messages ---

    async def create_session(self, session: SessionRecord) -> SessionRecord:
        conn = self._require_conn()
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO sessions (
                    id, title, channel, external_thread_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    session.id,
                    session.title,
                    session.channel,
                    session.external_thread_id,
                    session.created_at.isoformat(),
                    session.updated_at.isoformat(),
                ),
            )
            await conn.commit()
        return session

    async def get_session(self, session_id: str) -> SessionRecord | None:
        conn = self._require_conn()
        async with conn.execute("SELECT * FROM sessions WHERE id = ?", (session_id,)) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        return SessionRecord(
            id=row["id"],
            title=row["title"],
            channel=row["channel"],
            external_thread_id=row["external_thread_id"],
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
        )

    async def list_sessions(self, limit: int = 50) -> list[SessionRecord]:
        conn = self._require_conn()
        async with conn.execute(
            "SELECT * FROM sessions ORDER BY updated_at DESC LIMIT ?",
            (limit,),
        ) as cur:
            rows = await cur.fetchall()
        return [
            SessionRecord(
                id=row["id"],
                title=row["title"],
                channel=row["channel"],
                external_thread_id=row["external_thread_id"],
                created_at=datetime.fromisoformat(row["created_at"]),
                updated_at=datetime.fromisoformat(row["updated_at"]),
            )
            for row in rows
        ]

    async def add_message(self, message: MessageRecord) -> MessageRecord:
        conn = self._require_conn()
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO messages (
                    id, session_id, run_id, role, content, tool_summaries_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    message.id,
                    message.session_id,
                    message.run_id,
                    message.role,
                    message.content,
                    json.dumps(redact_secrets(message.tool_summaries)),
                    message.created_at.isoformat(),
                ),
            )
            await conn.execute(
                "UPDATE sessions SET updated_at = ? WHERE id = ?",
                (utc_now().isoformat(), message.session_id),
            )
            await conn.commit()
        return message

    async def list_messages(self, session_id: str, limit: int = 100) -> list[MessageRecord]:
        conn = self._require_conn()
        async with conn.execute(
            """
            SELECT * FROM messages
            WHERE session_id = ?
            ORDER BY created_at ASC
            LIMIT ?
            """,
            (session_id, limit),
        ) as cur:
            rows = await cur.fetchall()
        return [
            MessageRecord(
                id=row["id"],
                session_id=row["session_id"],
                run_id=row["run_id"],
                role=row["role"],
                content=row["content"],
                tool_summaries=json.loads(row["tool_summaries_json"]),
                created_at=datetime.fromisoformat(row["created_at"]),
            )
            for row in rows
        ]

    # --- Runs ---

    async def create_run(self, run: RunRecord) -> RunRecord:
        conn = self._require_conn()
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO runs (
                    id, session_id, command_type, status, input_payload_json,
                    output_text, error, checkpoints_json, idempotency_key,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run.id,
                    run.session_id,
                    run.command_type.value,
                    run.status.value,
                    json.dumps(redact_secrets(run.input_payload)),
                    run.output_text,
                    run.error,
                    json.dumps(redact_secrets(run.checkpoints)),
                    run.idempotency_key,
                    run.created_at.isoformat(),
                    run.updated_at.isoformat(),
                ),
            )
            await conn.commit()
        return run

    async def get_run(self, run_id: str) -> RunRecord | None:
        conn = self._require_conn()
        async with conn.execute("SELECT * FROM runs WHERE id = ?", (run_id,)) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        return self._row_to_run(row)

    async def get_run_by_idempotency_key(self, idempotency_key: str) -> RunRecord | None:
        conn = self._require_conn()
        async with conn.execute(
            "SELECT * FROM runs WHERE idempotency_key = ?",
            (idempotency_key,),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        return self._row_to_run(row)

    async def update_run_status(
        self,
        run_id: str,
        status: RunStatus,
        *,
        output_text: str | None = None,
        error: str | None = None,
        checkpoint: dict[str, Any] | None = None,
    ) -> RunRecord | None:
        conn = self._require_conn()
        async with self._write_lock:
            existing = await self.get_run(run_id)
            if existing is None:
                return None
            checkpoints = list(existing.checkpoints)
            if checkpoint is not None:
                checkpoints.append(redact_secrets(checkpoint))
            next_output = output_text if output_text is not None else existing.output_text
            next_error = error if error is not None else existing.error
            now = utc_now()
            await conn.execute(
                """
                UPDATE runs
                SET status = ?, output_text = ?, error = ?, checkpoints_json = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    status.value,
                    next_output,
                    next_error,
                    json.dumps(checkpoints),
                    now.isoformat(),
                    run_id,
                ),
            )
            await conn.commit()
        return await self.get_run(run_id)

    def _row_to_run(self, row: aiosqlite.Row) -> RunRecord:
        return RunRecord(
            id=row["id"],
            session_id=row["session_id"],
            command_type=CommandType(row["command_type"]),
            status=RunStatus(row["status"]),
            input_payload=json.loads(row["input_payload_json"]),
            output_text=row["output_text"],
            error=row["error"],
            checkpoints=json.loads(row["checkpoints_json"]),
            idempotency_key=row["idempotency_key"],
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
        )

    # --- Proposals (Atomic HITL State Machine) ---

    async def create_proposal(self, proposal: ProposalRecord) -> ProposalRecord:
        conn = self._require_conn()
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO proposals (
                    id, idempotency_key, status, source, session_id, finding_id,
                    target_agent, action_type, risk_level, title, rationale,
                    payload_json, created_at, expires_at, decided_by, decided_via,
                    decided_at, decision_comment, execution_result_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    proposal.id,
                    proposal.idempotency_key,
                    proposal.status.value,
                    proposal.source,
                    proposal.session_id,
                    proposal.finding_id,
                    proposal.target_agent,
                    proposal.action_type,
                    proposal.risk_level.value,
                    proposal.title,
                    proposal.rationale,
                    json.dumps(redact_secrets(proposal.payload)),
                    proposal.created_at.isoformat(),
                    proposal.expires_at.isoformat(),
                    proposal.decided_by,
                    proposal.decided_via,
                    proposal.decided_at.isoformat() if proposal.decided_at else None,
                    proposal.decision_comment,
                    json.dumps(proposal.execution_result)
                    if proposal.execution_result is not None
                    else None,
                ),
            )
            await conn.commit()
        return proposal

    async def get_proposal(self, proposal_id: str) -> ProposalRecord | None:
        conn = self._require_conn()
        async with conn.execute("SELECT * FROM proposals WHERE id = ?", (proposal_id,)) as cur:
            row = await cur.fetchone()
        return self._row_to_proposal(row) if row is not None else None

    async def list_proposals(
        self,
        *,
        status: ProposalStatus | None = None,
        limit: int = 50,
    ) -> list[ProposalRecord]:
        conn = self._require_conn()
        if status is not None:
            async with conn.execute(
                "SELECT * FROM proposals WHERE status = ? ORDER BY created_at DESC LIMIT ?",
                (status.value, limit),
            ) as cur:
                rows = await cur.fetchall()
        else:
            async with conn.execute(
                "SELECT * FROM proposals ORDER BY created_at DESC LIMIT ?",
                (limit,),
            ) as cur:
                rows = await cur.fetchall()
        return [self._row_to_proposal(row) for row in rows]

    async def _expire_stale_unlocked(self, conn: aiosqlite.Connection, ts: str) -> int:
        cur = await conn.execute(
            """
            UPDATE proposals
            SET status = ?
            WHERE status = ? AND expires_at <= ?
            """,
            (ProposalStatus.EXPIRED.value, ProposalStatus.PENDING.value, ts),
        )
        return cur.rowcount

    async def expire_stale_proposals(self, now: datetime | None = None) -> int:
        conn = self._require_conn()
        ts = (now or utc_now()).isoformat()
        # Cheap read-only pre-check avoids taking a SQLite write lock on GET requests.
        async with conn.execute(
            "SELECT 1 FROM proposals WHERE status = ? AND expires_at <= ? LIMIT 1",
            (ProposalStatus.PENDING.value, ts),
        ) as check_cur:
            if await check_cur.fetchone() is None:
                return 0
        async with self._write_lock:
            count = await self._expire_stale_unlocked(conn, ts)
            await conn.commit()
            return count

    async def approve_proposal(
        self,
        proposal_id: str,
        actor: OwnerIdentity,
        *,
        comment: str | None = None,
        now: datetime | None = None,
    ) -> ProposalRecord | None:
        """Atomically transition PENDING -> APPROVED only if unexpired.

        Returns the updated ProposalRecord if the transition succeeded, or None
        if the proposal does not exist, is already decided, or has expired.
        """
        conn = self._require_conn()
        ts = now or utc_now()
        ts_iso = ts.isoformat()
        async with self._write_lock:
            await self._expire_stale_unlocked(conn, ts_iso)
            cur = await conn.execute(
                """
                UPDATE proposals
                SET status = ?, decided_by = ?, decided_via = ?,
                    decided_at = ?, decision_comment = ?
                WHERE id = ? AND status = ? AND expires_at > ?
                """,
                (
                    ProposalStatus.APPROVED.value,
                    actor.owner_id,
                    actor.channel,
                    ts_iso,
                    comment,
                    proposal_id,
                    ProposalStatus.PENDING.value,
                    ts_iso,
                ),
            )
            await conn.commit()
            updated = cur.rowcount == 1
        if not updated:
            return None
        return await self.get_proposal(proposal_id)

    async def reject_proposal(
        self,
        proposal_id: str,
        actor: OwnerIdentity,
        *,
        reason: str | None = None,
        now: datetime | None = None,
    ) -> ProposalRecord | None:
        """Atomically transition PENDING -> REJECTED."""
        conn = self._require_conn()
        ts = now or utc_now()
        ts_iso = ts.isoformat()
        async with self._write_lock:
            await self._expire_stale_unlocked(conn, ts_iso)
            cur = await conn.execute(
                """
                UPDATE proposals
                SET status = ?, decided_by = ?, decided_via = ?,
                    decided_at = ?, decision_comment = ?
                WHERE id = ? AND status = ?
                """,
                (
                    ProposalStatus.REJECTED.value,
                    actor.owner_id,
                    actor.channel,
                    ts_iso,
                    reason,
                    proposal_id,
                    ProposalStatus.PENDING.value,
                ),
            )
            await conn.commit()
            updated = cur.rowcount == 1
        if not updated:
            return None
        return await self.get_proposal(proposal_id)

    async def complete_proposal_execution(
        self,
        proposal_id: str,
        *,
        succeeded: bool,
        result: dict[str, Any],
    ) -> ProposalRecord | None:
        """Atomically transition APPROVED -> EXECUTED or FAILED.

        Returns the updated record only if the proposal was in APPROVED state
        (preventing duplicate execution under XAUTOCLAIM redelivery).
        """
        conn = self._require_conn()
        target_status = ProposalStatus.EXECUTED if succeeded else ProposalStatus.FAILED
        async with self._write_lock:
            cur = await conn.execute(
                """
                UPDATE proposals
                SET status = ?, execution_result_json = ?
                WHERE id = ? AND status = ?
                """,
                (
                    target_status.value,
                    json.dumps(redact_secrets(result)),
                    proposal_id,
                    ProposalStatus.APPROVED.value,
                ),
            )
            await conn.commit()
            updated = cur.rowcount == 1
        if not updated:
            return None
        return await self.get_proposal(proposal_id)

    def _row_to_proposal(self, row: aiosqlite.Row) -> ProposalRecord:
        return ProposalRecord(
            id=row["id"],
            idempotency_key=row["idempotency_key"],
            status=ProposalStatus(row["status"]),
            source=row["source"],
            session_id=row["session_id"],
            finding_id=row["finding_id"],
            target_agent=row["target_agent"],
            action_type=row["action_type"],
            risk_level=RiskLevel(row["risk_level"]),
            title=row["title"],
            rationale=row["rationale"],
            payload=json.loads(row["payload_json"]),
            created_at=datetime.fromisoformat(row["created_at"]),
            expires_at=datetime.fromisoformat(row["expires_at"]),
            decided_by=row["decided_by"],
            decided_via=row["decided_via"],
            decided_at=datetime.fromisoformat(row["decided_at"]) if row["decided_at"] else None,
            decision_comment=row["decision_comment"],
            execution_result=(
                json.loads(row["execution_result_json"])
                if row["execution_result_json"] is not None
                else None
            ),
        )

    # --- Stream Cursors (CleanKoda Resumable SSE) ---

    async def get_stream_cursor(self, source: str) -> str | None:
        conn = self._require_conn()
        async with conn.execute(
            "SELECT cursor FROM stream_cursors WHERE source = ?",
            (source,),
        ) as cur:
            row = await cur.fetchone()
        return str(row["cursor"]) if row is not None else None

    async def set_stream_cursor(self, source: str, cursor: str) -> None:
        conn = self._require_conn()
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO stream_cursors (source, cursor, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(source) DO UPDATE SET cursor = excluded.cursor,
                    updated_at = excluded.updated_at
                """,
                (source, cursor, utc_now().isoformat()),
            )
            await conn.commit()

    # --- Findings & Agent Snapshots ---

    async def create_finding(self, finding: FindingRecord) -> FindingRecord:
        conn = self._require_conn()
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO findings (
                    id, rule_id, source_agent, dedupe_key, severity,
                    title, details_json, summary, acknowledged, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    finding.id,
                    finding.rule_id,
                    finding.source_agent,
                    finding.dedupe_key,
                    finding.severity.value,
                    finding.title,
                    json.dumps(redact_secrets(finding.details)),
                    finding.summary,
                    int(finding.acknowledged),
                    finding.created_at.isoformat(),
                ),
            )
            await conn.commit()
        return finding

    async def get_finding(self, finding_id: str) -> FindingRecord | None:
        conn = self._require_conn()
        async with conn.execute("SELECT * FROM findings WHERE id = ?", (finding_id,)) as cur:
            row = await cur.fetchone()
        return self._row_to_finding(row) if row is not None else None

    async def has_recent_finding(
        self,
        dedupe_key: str,
        *,
        cooldown_seconds: int,
        now: datetime | None = None,
    ) -> bool:
        """Return True if an identical dedupe_key was already persisted inside cooldown."""
        conn = self._require_conn()
        cutoff = ((now or utc_now()) - timedelta(seconds=max(0, cooldown_seconds))).isoformat()
        async with conn.execute(
            """
            SELECT 1 FROM findings
            WHERE dedupe_key = ? AND created_at >= ?
            LIMIT 1
            """,
            (dedupe_key, cutoff),
        ) as cur:
            row = await cur.fetchone()
        return row is not None

    async def update_finding_summary(
        self,
        finding_id: str,
        summary: str,
    ) -> FindingRecord | None:
        conn = self._require_conn()
        async with self._write_lock:
            cur = await conn.execute(
                "UPDATE findings SET summary = ? WHERE id = ?",
                (summary, finding_id),
            )
            await conn.commit()
            updated = cur.rowcount == 1
        if not updated:
            return None
        return await self.get_finding(finding_id)

    async def acknowledge_finding(self, finding_id: str) -> FindingRecord | None:
        conn = self._require_conn()
        async with self._write_lock:
            cur = await conn.execute(
                "UPDATE findings SET acknowledged = 1 WHERE id = ?",
                (finding_id,),
            )
            await conn.commit()
            updated = cur.rowcount == 1
        if not updated:
            return None
        return await self.get_finding(finding_id)

    async def list_findings(
        self,
        *,
        limit: int = 50,
        acknowledged: bool | None = None,
    ) -> list[FindingRecord]:
        conn = self._require_conn()
        if acknowledged is None:
            async with conn.execute(
                "SELECT * FROM findings ORDER BY created_at DESC LIMIT ?",
                (limit,),
            ) as cur:
                rows = await cur.fetchall()
        else:
            async with conn.execute(
                "SELECT * FROM findings WHERE acknowledged = ? ORDER BY created_at DESC LIMIT ?",
                (int(acknowledged), limit),
            ) as cur:
                rows = await cur.fetchall()
        return [self._row_to_finding(row) for row in rows]

    def _row_to_finding(self, row: aiosqlite.Row) -> FindingRecord:
        return FindingRecord(
            id=row["id"],
            rule_id=row["rule_id"],
            source_agent=row["source_agent"],
            dedupe_key=row["dedupe_key"],
            severity=FindingSeverity(row["severity"]),
            title=row["title"],
            details=json.loads(row["details_json"]),
            summary=row["summary"],
            acknowledged=bool(row["acknowledged"]),
            created_at=datetime.fromisoformat(row["created_at"]),
        )

    async def upsert_agent_snapshot(self, snapshot: AgentSnapshot) -> None:
        conn = self._require_conn()
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO agent_snapshots (agent_id, snapshot_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(agent_id) DO UPDATE SET snapshot_json = excluded.snapshot_json,
                    updated_at = excluded.updated_at
                """,
                (
                    snapshot.agent_id,
                    snapshot.model_dump_json(),
                    snapshot.updated_at.isoformat(),
                ),
            )
            await conn.commit()

    async def list_agent_snapshots(self) -> dict[str, AgentSnapshot]:
        conn = self._require_conn()
        async with conn.execute("SELECT agent_id, snapshot_json FROM agent_snapshots") as cur:
            rows = await cur.fetchall()
        return {
            str(row["agent_id"]): AgentSnapshot.model_validate_json(row["snapshot_json"])
            for row in rows
        }

    # --- Append-Only Audit Log ---

    async def append_audit(self, entry: AuditEntry) -> AuditEntry:
        conn = self._require_conn()
        safe_metadata = redact_secrets(entry.metadata)
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO audit_log (
                    id, actor, channel, action, target, metadata_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    entry.id,
                    entry.actor,
                    entry.channel,
                    entry.action,
                    entry.target,
                    json.dumps(safe_metadata),
                    entry.created_at.isoformat(),
                ),
            )
            await conn.commit()
        return entry.model_copy(update={"metadata": safe_metadata})

    async def list_audit_entries(self, limit: int = 100) -> list[AuditEntry]:
        conn = self._require_conn()
        async with conn.execute(
            "SELECT * FROM audit_log ORDER BY created_at DESC LIMIT ?",
            (limit,),
        ) as cur:
            rows = await cur.fetchall()
        return [
            AuditEntry(
                id=row["id"],
                actor=row["actor"],
                channel=row["channel"],
                action=row["action"],
                target=row["target"],
                metadata=json.loads(row["metadata_json"]),
                created_at=datetime.fromisoformat(row["created_at"]),
            )
            for row in rows
        ]
