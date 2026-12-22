"""Deterministic observer ingesting CleanKoda task SSE & FlowKoda snapshots (koda-observer)."""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any

from koda.connectors.cleankoda import CleanKodaConnector
from koda.connectors.flowkoda import FlowKodaConnector
from koda.domain.models import (
    AuditEntry,
    CommandEnvelope,
    CommandType,
    EventType,
    FindingRecord,
    ProposalRecord,
    ProposalStatus,
    RunRecord,
    RunStatus,
    StreamEventEnvelope,
)
from koda.observer.rules import (
    ObserverRuleConfig,
    RuleFinding,
    evaluate_cleankoda_snapshot,
    evaluate_cleankoda_sse_event,
    evaluate_flowkoda_snapshot,
)
from koda.storage.repository import KodaRepository
from koda.streams.broker import StreamBroker
from koda.streams.keys import (
    COCKPIT_EVENTS_MAXLEN,
    COCKPIT_EVENTS_STREAM,
    COMMANDS_MAXLEN,
    COMMANDS_STREAM,
)

_ACTIVE_CLEANKODA_STATUSES: frozenset[str] = frozenset({"queued", "pending", "running", "active"})


class KodaObserver:
    """Zero-LLM deterministic watchdog publishing live status, findings & HITL proposals."""

    def __init__(
        self,
        *,
        repo: KodaRepository,
        broker: StreamBroker,
        cleankoda: CleanKodaConnector,
        flowkoda: FlowKodaConnector,
        poll_interval_seconds: float = 10.0,
        cooldown_seconds: int = 1800,
        rule_config: ObserverRuleConfig | None = None,
        enrich_with_llm: bool = False,
        max_queue_depth: int = 100,
    ) -> None:
        self._repo = repo
        self._broker = broker
        self._cleankoda = cleankoda
        self._flowkoda = flowkoda
        self._poll_interval = poll_interval_seconds
        self._cooldown_seconds = cooldown_seconds
        self._rule_config = rule_config or ObserverRuleConfig()
        self._enrich_with_llm = enrich_with_llm
        self._max_queue_depth = max_queue_depth
        self._active_task_streams: dict[str, asyncio.Task[None]] = {}

    @staticmethod
    def task_cursor_source(task_id: str) -> str:
        """Return durable cursor key for a specific CleanKoda task SSE stream."""
        return f"cleankoda:task:{task_id}"

    async def _publish_cockpit_event(self, event: EventType, data: dict[str, Any]) -> str:
        env = StreamEventEnvelope(event=event, data=data)
        return await self._broker.xadd(
            COCKPIT_EVENTS_STREAM,
            {"event": env.event.value, "payload": env.model_dump_json()},
            maxlen=COCKPIT_EVENTS_MAXLEN,
        )

    async def _has_equivalent_pending_proposal(
        self,
        *,
        target_agent: str,
        action_type: str,
        payload: dict[str, Any],
    ) -> bool:
        pending = await self._repo.list_proposals(status=ProposalStatus.PENDING, limit=100)
        for existing in pending:
            if (
                existing.target_agent == target_agent
                and existing.action_type == action_type
                and existing.payload == payload
            ):
                return True
        return False

    async def _process_rule_findings(self, rule_findings: list[RuleFinding]) -> list[FindingRecord]:
        created: list[FindingRecord] = []
        for rf in rule_findings:
            if await self._repo.has_recent_finding(
                rf.dedupe_key,
                cooldown_seconds=self._cooldown_seconds,
            ):
                continue

            finding = FindingRecord(
                rule_id=rf.rule_id,
                source_agent=rf.source_agent,
                dedupe_key=rf.dedupe_key,
                severity=rf.severity,
                title=rf.title,
                details=rf.details,
            )
            await self._repo.create_finding(finding)
            await self._repo.append_audit(
                AuditEntry(
                    actor="koda-observer",
                    channel="observer",
                    action="observer.finding_created",
                    target=finding.id,
                    metadata={
                        "rule_id": finding.rule_id,
                        "dedupe_key": finding.dedupe_key,
                        "severity": finding.severity.value,
                    },
                )
            )
            await self._publish_cockpit_event(
                EventType.OBSERVER_FINDING,
                finding.model_dump(mode="json"),
            )
            created.append(finding)

            # Attach deterministic HITL Action Proposal (never auto-executed)
            if rf.proposal_draft is not None:
                draft = rf.proposal_draft
                already_pending = await self._has_equivalent_pending_proposal(
                    target_agent=draft.target_agent,
                    action_type=draft.action_type,
                    payload=draft.payload,
                )
                if not already_pending:
                    proposal = ProposalRecord(
                        source="observer",
                        finding_id=finding.id,
                        target_agent=draft.target_agent,
                        action_type=draft.action_type,
                        risk_level=draft.risk_level,
                        title=draft.title,
                        rationale=draft.rationale,
                        payload=draft.payload,
                    )
                    await self._repo.create_proposal(proposal)
                    await self._repo.append_audit(
                        AuditEntry(
                            actor="koda-observer",
                            channel="observer",
                            action="proposal.created",
                            target=proposal.id,
                            metadata={
                                "finding_id": finding.id,
                                "target_agent": proposal.target_agent,
                                "action_type": proposal.action_type,
                            },
                        )
                    )
                    await self._publish_cockpit_event(
                        EventType.PROPOSAL_CREATED,
                        proposal.model_dump(mode="json"),
                    )

            # Optionally enqueue bounded read-only LLM enrichment onto koda:commands
            if self._enrich_with_llm and await self._broker.xlen(COMMANDS_STREAM) < (
                self._max_queue_depth
            ):
                run = RunRecord(
                    command_type=CommandType.FINDING_ENRICH,
                    status=RunStatus.QUEUED,
                    input_payload={"finding_id": finding.id},
                    idempotency_key=f"enrich:{finding.id}",
                )
                await self._repo.create_run(run)
                cmd = CommandEnvelope(
                    run_id=run.id,
                    command_type=CommandType.FINDING_ENRICH,
                    payload={"finding_id": finding.id},
                )
                await self._broker.xadd(
                    COMMANDS_STREAM,
                    {"run_id": run.id, "payload": cmd.model_dump_json()},
                    maxlen=COMMANDS_MAXLEN,
                )

        return created

    async def sync_snapshots_once(self) -> list[FindingRecord]:
        """Refresh snapshots, evaluate deterministic rules, and emit findings/proposals."""
        ck_snap = await self._cleankoda.snapshot()
        await self._repo.upsert_agent_snapshot(ck_snap)
        await self._publish_cockpit_event(
            EventType.AGENT_STATUS_CHANGED,
            ck_snap.model_dump(mode="json"),
        )
        ck_findings = await self._process_rule_findings(
            evaluate_cleankoda_snapshot(ck_snap, self._rule_config)
        )

        fk_snap = await self._flowkoda.snapshot()
        await self._repo.upsert_agent_snapshot(fk_snap)
        await self._publish_cockpit_event(
            EventType.FLOWKODA_SNAPSHOT,
            fk_snap.model_dump(mode="json"),
        )
        fk_findings = await self._process_rule_findings(
            evaluate_flowkoda_snapshot(fk_snap, self._rule_config)
        )

        # Attach per-task resumable SSE followers to any active CleanKoda tasks
        if ck_snap.health.reachable:
            tasks = ck_snap.summary.get("tasks", [])
            if isinstance(tasks, list):
                for item in tasks:
                    if not isinstance(item, dict):
                        continue
                    task_id = item.get("task_id")
                    status = str(item.get("status", "")).lower()
                    if (
                        isinstance(task_id, str)
                        and status in _ACTIVE_CLEANKODA_STATUSES
                        and task_id not in self._active_task_streams
                    ):
                        self._active_task_streams[task_id] = asyncio.create_task(
                            self._follow_cleankoda_task(task_id)
                        )

        return [*ck_findings, *fk_findings]

    async def consume_cleankoda_task_sse_once(self, task_id: str) -> int:
        """Consume a CleanKoda task's resumable SSE stream using persisted `Last-Event-ID`."""
        cursor_source = self.task_cursor_source(task_id)
        cursor = await self._repo.get_stream_cursor(cursor_source)
        seen_count = 0
        async for sse_id, event_name, payload in self._cleankoda.stream_task_events(
            task_id,
            last_event_id=cursor,
        ):
            if sse_id is not None and sse_id == cursor:
                continue
            await self._publish_cockpit_event(
                EventType.CLEANKODA_EVENT,
                {
                    "task_id": task_id,
                    "sse_id": sse_id,
                    "event": event_name,
                    "data": payload,
                },
            )
            await self._process_rule_findings(
                evaluate_cleankoda_sse_event(task_id, event_name, payload)
            )
            if sse_id is not None:
                await self._repo.set_stream_cursor(cursor_source, sse_id)
                cursor = sse_id
            seen_count += 1
        return seen_count

    async def _follow_cleankoda_task(self, task_id: str) -> None:
        try:
            await self.consume_cleankoda_task_sse_once(task_id)
        except Exception:
            pass
        finally:
            self._active_task_streams.pop(task_id, None)

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Run periodic agent snapshot sync and per-task CleanKoda SSE followers."""
        stop = stop_event or asyncio.Event()
        try:
            while not stop.is_set():
                await self.sync_snapshots_once()
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self._poll_interval)
                except TimeoutError:
                    continue
        finally:
            for task in list(self._active_task_streams.values()):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            self._active_task_streams.clear()
