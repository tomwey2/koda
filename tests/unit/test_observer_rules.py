"""Unit tests for pure deterministic watchdog rules (zero LLM, zero I/O)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from koda.domain.models import AgentHealth, AgentSnapshot, FindingSeverity, RiskLevel
from koda.observer.rules import (
    ObserverRuleConfig,
    evaluate_cleankoda_snapshot,
    evaluate_cleankoda_sse_event,
    evaluate_flowkoda_snapshot,
)


def test_flowkoda_rules_audit_overdue_approval_and_saga() -> None:
    now = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    overdue_since = (now - timedelta(minutes=45)).isoformat()
    fresh_since = (now - timedelta(minutes=3)).isoformat()

    snap = AgentSnapshot(
        agent_id="flowkoda",
        health=AgentHealth(agent_id="flowkoda", reachable=True, status="ok"),
        summary={
            "audit_chain": {"valid": False, "entries_checked": 17, "error": "hash mismatch"},
            "pending_approvals": [
                {
                    "workflow": "RmaClaimWorkflow",
                    "key": "RMA-OVERDUE-1",
                    "waiting_since": overdue_since,
                    "policy_decision": "REQUIRE_APPROVAL",
                    "reason_codes": ["AMOUNT_EXCEEDS_AUTO_LIMIT"],
                },
                {
                    "workflow": "RmaClaimWorkflow",
                    "key": "RMA-FRESH-2",
                    "waiting_since": fresh_since,
                    "policy_decision": "REQUIRE_APPROVAL",
                },
            ],
            "workflows": [
                {
                    "workflow": "RmaClaimWorkflow",
                    "key": "RMA-SAGA-1",
                    "stage": "compensated",
                    "updated_at": now.isoformat(),
                }
            ],
        },
    )

    findings = evaluate_flowkoda_snapshot(
        snap,
        ObserverRuleConfig(approval_sla_minutes=15),
        now=now,
    )
    by_rule = {f.rule_id: f for f in findings}
    assert set(by_rule.keys()) == {
        "fk.audit_chain_broken",
        "fk.approval_overdue",
        "fk.saga_compensated",
    }

    assert by_rule["fk.audit_chain_broken"].severity is FindingSeverity.CRITICAL
    overdue = by_rule["fk.approval_overdue"]
    assert overdue.dedupe_key == "fk.approval_overdue:RmaClaimWorkflow:RMA-OVERDUE-1"
    assert overdue.proposal_draft is not None
    assert overdue.proposal_draft.target_agent == "flowkoda"
    assert overdue.proposal_draft.action_type == "flowkoda.record_approval"
    assert overdue.proposal_draft.risk_level is RiskLevel.HIGH
    assert overdue.proposal_draft.payload["key"] == "RMA-OVERDUE-1"
    assert overdue.proposal_draft.payload["action"] == "APPROVED"


def test_cleankoda_rules_policy_denied_failed_and_stalled() -> None:
    now = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    stalled_at = (now - timedelta(minutes=30)).isoformat()

    snap = AgentSnapshot(
        agent_id="cleankoda",
        health=AgentHealth(agent_id="cleankoda", reachable=True, status="ok"),
        summary={
            "policy_denials": 2,
            "tasks": [
                {"task_id": "t-fail", "status": "failed", "error": "pytest exited 1"},
                {"task_id": "t-stall", "status": "running", "updated_at": stalled_at},
            ],
        },
    )

    findings = evaluate_cleankoda_snapshot(
        snap,
        ObserverRuleConfig(task_stall_minutes=15),
        now=now,
    )
    by_rule = {f.rule_id: f for f in findings}
    assert set(by_rule.keys()) == {"ck.policy_denied", "ck.task_failed", "ck.task_stalled"}

    stalled = by_rule["ck.task_stalled"]
    assert stalled.proposal_draft is not None
    assert stalled.proposal_draft.target_agent == "cleankoda"
    assert stalled.proposal_draft.action_type == "cleankoda.cancel_task"
    assert stalled.proposal_draft.payload == {"task_id": "t-stall"}


def test_cleankoda_sse_event_rules() -> None:
    denied = evaluate_cleankoda_sse_event(
        "t-9",
        "policy.denied",
        {"method": "fs.read", "reason": ".env blocked"},
    )
    assert len(denied) == 1
    assert denied[0].rule_id == "ck.policy_denied"

    failed = evaluate_cleankoda_sse_event("t-9", "task.failed", {"error": "boom"})
    assert len(failed) == 1
    assert failed[0].rule_id == "ck.task_failed"
