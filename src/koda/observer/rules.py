"""Pure deterministic watchdog rules operating on agent snapshots and SSE events.

Zero LLM calls and zero I/O live in this module (AGENTS.md Section 1.4).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from koda.domain.models import AgentSnapshot, FindingSeverity, RiskLevel, utc_now

_ACTIVE_TASK_STATUSES: frozenset[str] = frozenset({"queued", "pending", "running", "active"})
_FAILED_TASK_STATUSES: frozenset[str] = frozenset({"failed", "error"})


@dataclass(frozen=True)
class ObserverRuleConfig:
    """Thresholds controlling deterministic watchdog alerts."""

    approval_sla_minutes: int = 15
    task_stall_minutes: int = 15


@dataclass(frozen=True)
class ProposalDraft:
    """Deterministic HITL Action Proposal suggested by a watchdog rule (never auto-executed)."""

    target_agent: str
    action_type: str
    risk_level: RiskLevel
    title: str
    rationale: str
    payload: dict[str, Any]


@dataclass(frozen=True)
class RuleFinding:
    """Structured output of a deterministic watchdog rule evaluation."""

    rule_id: str
    source_agent: str
    dedupe_key: str
    severity: FindingSeverity
    title: str
    details: dict[str, Any] = field(default_factory=dict)
    proposal_draft: ProposalDraft | None = None


def _parse_iso_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    raw = value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def evaluate_flowkoda_snapshot(
    snapshot: AgentSnapshot,
    config: ObserverRuleConfig,
    *,
    now: datetime | None = None,
) -> list[RuleFinding]:
    """Evaluate deterministic FlowKoda monitoring rules on a sanitized snapshot."""
    if not snapshot.health.reachable:
        return []

    ts_now = now or utc_now()
    findings: list[RuleFinding] = []
    summary = snapshot.summary

    # 1. Audit hash-chain integrity check
    audit = summary.get("audit_chain")
    if isinstance(audit, dict) and audit.get("valid") is False:
        checked = audit.get("entries_checked", 0)
        findings.append(
            RuleFinding(
                rule_id="fk.audit_chain_broken",
                source_agent="flowkoda",
                dedupe_key=f"fk.audit_chain_broken:{checked}",
                severity=FindingSeverity.CRITICAL,
                title="FlowKoda audit hash chain verification failed",
                details={
                    "entries_checked": checked,
                    "error": audit.get("error"),
                },
            )
        )

    # 2. Overdue HITL approvals -> Finding + suggested HITL Action Proposal
    sla = timedelta(minutes=max(0, config.approval_sla_minutes))
    pending = summary.get("pending_approvals", [])
    if isinstance(pending, list):
        for item in pending:
            if not isinstance(item, dict):
                continue
            workflow = str(item.get("workflow", "")).strip()
            key = str(item.get("key", "")).strip()
            if not workflow or not key:
                continue
            since = (
                _parse_iso_datetime(item.get("waiting_since"))
                or _parse_iso_datetime(item.get("updated_at"))
                or _parse_iso_datetime(item.get("created_at"))
            )
            if since is None or (ts_now - since) < sla:
                continue
            waiting_minutes = int((ts_now - since).total_seconds() // 60)
            reasons = item.get("reason_codes", [])
            findings.append(
                RuleFinding(
                    rule_id="fk.approval_overdue",
                    source_agent="flowkoda",
                    dedupe_key=f"fk.approval_overdue:{workflow}:{key}",
                    severity=FindingSeverity.WARNING,
                    title=f"FlowKoda approval overdue: {workflow}/{key} ({waiting_minutes}m)",
                    details={
                        "workflow": workflow,
                        "key": key,
                        "waiting_minutes": waiting_minutes,
                        "policy_decision": item.get("policy_decision"),
                        "reason_codes": reasons if isinstance(reasons, list) else [],
                    },
                    proposal_draft=ProposalDraft(
                        target_agent="flowkoda",
                        action_type="flowkoda.record_approval",
                        risk_level=RiskLevel.HIGH,
                        title=f"Approve FlowKoda {workflow}/{key}",
                        rationale=(
                            f"Workflow {workflow}/{key} has been waiting for HITL approval for "
                            f"{waiting_minutes} minute(s) (SLA: {config.approval_sla_minutes}m). "
                            "Approve or reject explicitly to unblock execution."
                        ),
                        payload={
                            "workflow": workflow,
                            "key": key,
                            "action": "APPROVED",
                            "comment": "Approved by owner via Koda Watchdog Inbox",
                        },
                    ),
                )
            )

    # 3. Saga compensation rollbacks
    workflows = summary.get("workflows", [])
    if isinstance(workflows, list):
        for item in workflows:
            if not isinstance(item, dict):
                continue
            stage = str(item.get("stage", "")).lower()
            if stage != "compensated":
                continue
            workflow = str(item.get("workflow", "")).strip()
            key = str(item.get("key", "")).strip()
            if not workflow or not key:
                continue
            findings.append(
                RuleFinding(
                    rule_id="fk.saga_compensated",
                    source_agent="flowkoda",
                    dedupe_key=f"fk.saga_compensated:{workflow}:{key}",
                    severity=FindingSeverity.WARNING,
                    title=f"FlowKoda Saga compensation triggered: {workflow}/{key}",
                    details={
                        "workflow": workflow,
                        "key": key,
                        "stage": stage,
                        "updated_at": item.get("updated_at"),
                    },
                )
            )

    return findings


def evaluate_cleankoda_snapshot(
    snapshot: AgentSnapshot,
    config: ObserverRuleConfig,
    *,
    now: datetime | None = None,
) -> list[RuleFinding]:
    """Evaluate deterministic CleanKoda monitoring rules on a snapshot."""
    if not snapshot.health.reachable:
        return []

    ts_now = now or utc_now()
    findings: list[RuleFinding] = []
    summary = snapshot.summary

    # 1. Policy Engine denials
    denials = summary.get("policy_denials", 0)
    if isinstance(denials, int) and denials > 0:
        findings.append(
            RuleFinding(
                rule_id="ck.policy_denied",
                source_agent="cleankoda",
                dedupe_key=f"ck.policy_denied:{denials}",
                severity=FindingSeverity.WARNING,
                title=f"CleanKoda Policy Engine recorded {denials} DENY event(s)",
                details={"policy_denials": denials},
            )
        )

    # 2. Failed or stalled coding tasks
    stall_window = timedelta(minutes=max(0, config.task_stall_minutes))
    tasks = summary.get("tasks", [])
    if isinstance(tasks, list):
        for task in tasks:
            if not isinstance(task, dict):
                continue
            task_id = str(task.get("task_id", "")).strip()
            if not task_id:
                continue
            status = str(task.get("status", "")).lower()

            if status in _FAILED_TASK_STATUSES:
                findings.append(
                    RuleFinding(
                        rule_id="ck.task_failed",
                        source_agent="cleankoda",
                        dedupe_key=f"ck.task_failed:{task_id}",
                        severity=FindingSeverity.WARNING,
                        title=f"CleanKoda coding task failed: {task_id}",
                        details={
                            "task_id": task_id,
                            "status": status,
                            "error": task.get("error"),
                        },
                    )
                )
            elif status in _ACTIVE_TASK_STATUSES:
                last_ts = (
                    _parse_iso_datetime(task.get("updated_at"))
                    or _parse_iso_datetime(task.get("started_at"))
                    or _parse_iso_datetime(task.get("created_at"))
                )
                if last_ts is not None and (ts_now - last_ts) >= stall_window:
                    stalled_min = int((ts_now - last_ts).total_seconds() // 60)
                    findings.append(
                        RuleFinding(
                            rule_id="ck.task_stalled",
                            source_agent="cleankoda",
                            dedupe_key=f"ck.task_stalled:{task_id}",
                            severity=FindingSeverity.WARNING,
                            title=f"CleanKoda task appears stalled: {task_id} ({stalled_min}m)",
                            details={
                                "task_id": task_id,
                                "status": status,
                                "stalled_minutes": stalled_min,
                            },
                            proposal_draft=ProposalDraft(
                                target_agent="cleankoda",
                                action_type="cleankoda.cancel_task",
                                risk_level=RiskLevel.LOW,
                                title=f"Cancel stalled CleanKoda task {task_id}",
                                rationale=(
                                    f"Task {task_id} has been in {status!r} state for "
                                    f"{stalled_min} minute(s) (threshold: "
                                    f"{config.task_stall_minutes}m)."
                                ),
                                payload={"task_id": task_id},
                            ),
                        )
                    )

    return findings


def evaluate_cleankoda_sse_event(
    task_id: str,
    event_name: str,
    payload: dict[str, Any],
) -> list[RuleFinding]:
    """Evaluate deterministic rules immediately on incoming CleanKoda SSE events."""
    normalized = event_name.strip().lower()
    if normalized == "policy.denied":
        method = str(payload.get("method", "unknown"))
        return [
            RuleFinding(
                rule_id="ck.policy_denied",
                source_agent="cleankoda",
                dedupe_key=f"ck.policy_denied:task:{task_id}:{method}",
                severity=FindingSeverity.WARNING,
                title=f"CleanKoda blocked RPC during task {task_id} ({method})",
                details={"task_id": task_id, "method": method, "reason": payload.get("reason")},
            )
        ]
    if normalized in {"task.failed", "task.error"}:
        return [
            RuleFinding(
                rule_id="ck.task_failed",
                source_agent="cleankoda",
                dedupe_key=f"ck.task_failed:{task_id}",
                severity=FindingSeverity.WARNING,
                title=f"CleanKoda task failed: {task_id}",
                details={"task_id": task_id, "error": payload.get("error")},
            )
        ]
    return []
