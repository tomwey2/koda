"""FlowKoda read/status and HITL-proxy connector with untrusted-data isolation."""

from __future__ import annotations

from typing import Any

import httpx

from koda.connectors.base import ExecutionResult, ProposalActionSpec, ToolSpec
from koda.domain.models import (
    AgentHealth,
    AgentSnapshot,
    OwnerIdentity,
    ProposalRecord,
    RiskLevel,
    ToolScope,
    utc_now,
)

UNTRUSTED_TEXT_FIELDS: frozenset[str] = frozenset(
    {
        "customer_message",
        "raw_email",
        "external_body",
        "ticket_body",
        "raw_payload",
    }
)


def strip_untrusted_fields(data: Any) -> Any:
    """Strip untrusted external free-text fields by default to mitigate prompt injection."""
    if isinstance(data, dict):
        sanitized: dict[str, Any] = {}
        for k, v in data.items():
            if str(k).lower() in UNTRUSTED_TEXT_FIELDS:
                sanitized[str(k)] = "[OMITTED_UNTRUSTED_TEXT]"
            else:
                sanitized[str(k)] = strip_untrusted_fields(v)
        return sanitized
    if isinstance(data, list):
        return [strip_untrusted_fields(item) for item in data]
    return data


class FlowKodaConnector:
    """Adapter for FlowKoda business-workflow status, approvals, and audit checks."""

    agent_id = "flowkoda"

    HEALTH_PATH = "/health"
    WORKFLOWS_PATH = "/api/v1/workflows"
    APPROVALS_PATH = "/api/v1/approvals/pending"
    AUDIT_VERIFY_PATH = "/api/v1/audit/verify"

    def __init__(
        self,
        base_url: str,
        *,
        api_token: str = "",
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_token = api_token
        self._external_client = client
        self._timeout = timeout_seconds

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self._api_token:
            headers["Authorization"] = f"Bearer {self._api_token}"
        return headers

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        return httpx.AsyncClient(base_url=self._base_url, timeout=self._timeout)

    async def health(self) -> AgentHealth:
        own_client = self._external_client is None
        client = self._client()
        try:
            resp = await client.get(self.HEALTH_PATH, headers=self._headers())
            if resp.status_code < 400:
                detail = "FlowKoda facade reachable"
                try:
                    data = resp.json()
                    if isinstance(data, dict):
                        plugins = data.get("plugins")
                        if isinstance(plugins, list) and plugins:
                            detail = f"Online ({len(plugins)} workflow plugin(s))"
                except ValueError:
                    pass
                return AgentHealth(
                    agent_id=self.agent_id,
                    reachable=True,
                    status="ok",
                    detail=detail,
                    checked_at=utc_now(),
                )
            return AgentHealth(
                agent_id=self.agent_id,
                reachable=False,
                status="degraded",
                detail=f"HTTP {resp.status_code}",
                checked_at=utc_now(),
            )
        except Exception as exc:
            return AgentHealth(
                agent_id=self.agent_id,
                reachable=False,
                status="offline",
                detail=str(exc),
                checked_at=utc_now(),
            )
        finally:
            if own_client:
                await client.aclose()

    async def _get_sanitized(self, path: str) -> dict[str, Any]:
        own_client = self._external_client is None
        client = self._client()
        try:
            resp = await client.get(path, headers=self._headers())
            resp.raise_for_status()
            raw = resp.json()
            cleaned = strip_untrusted_fields(raw)
            return cleaned if isinstance(cleaned, dict) else {"items": cleaned}
        except Exception as exc:
            return {"error": str(exc), "degraded": True}
        finally:
            if own_client:
                await client.aclose()

    async def list_workflows(self) -> dict[str, Any]:
        return await self._get_sanitized(self.WORKFLOWS_PATH)

    async def get_workflow_status(self, workflow: str, key: str) -> dict[str, Any]:
        return await self._get_sanitized(f"{self.WORKFLOWS_PATH}/{workflow}/{key}")

    async def list_pending_approvals(self) -> dict[str, Any]:
        return await self._get_sanitized(self.APPROVALS_PATH)

    async def verify_audit_chain(self) -> dict[str, Any]:
        return await self._get_sanitized(self.AUDIT_VERIFY_PATH)

    async def snapshot(self) -> AgentSnapshot:
        agent_health = await self.health()
        summary: dict[str, Any] = {
            "plugins": [],
            "pending_approvals": [],
            "workflows": [],
            "audit_chain": None,
        }
        if agent_health.reachable:
            approvals = await self.list_pending_approvals()
            workflows = await self.list_workflows()
            audit = await self.verify_audit_chain()
            summary = {
                "plugins": workflows.get("plugins", []),
                "pending_approvals": approvals.get("items", approvals.get("approvals", [])),
                "workflows": workflows.get("items", workflows.get("workflows", [])),
                "audit_chain": audit,
            }
        return AgentSnapshot(
            agent_id=self.agent_id,
            health=agent_health,
            summary=summary,
            updated_at=utc_now(),
        )

    def read_tools(self) -> list[ToolSpec]:
        async def _list_wf(_args: dict[str, Any]) -> dict[str, Any]:
            return await self.list_workflows()

        async def _status(args: dict[str, Any]) -> dict[str, Any]:
            return await self.get_workflow_status(str(args["workflow"]), str(args["key"]))

        async def _pending(_args: dict[str, Any]) -> dict[str, Any]:
            return await self.list_pending_approvals()

        async def _verify(_args: dict[str, Any]) -> dict[str, Any]:
            return await self.verify_audit_chain()

        return [
            ToolSpec(
                name="flowkoda.list_workflows",
                description="List FlowKoda workflow plugins and recent sanitized workflow states.",
                scope=ToolScope.READ,
                parameters_schema={"type": "object", "properties": {}},
                handler=_list_wf,
            ),
            ToolSpec(
                name="flowkoda.get_workflow_status",
                description="Get sanitized status metadata for a FlowKoda workflow instance.",
                scope=ToolScope.READ,
                parameters_schema={
                    "type": "object",
                    "properties": {
                        "workflow": {"type": "string"},
                        "key": {"type": "string"},
                    },
                    "required": ["workflow", "key"],
                },
                handler=_status,
            ),
            ToolSpec(
                name="flowkoda.list_pending_approvals",
                description="List FlowKoda workflows currently waiting for HITL approval.",
                scope=ToolScope.READ,
                parameters_schema={"type": "object", "properties": {}},
                handler=_pending,
            ),
            ToolSpec(
                name="flowkoda.verify_audit_chain",
                description="Verify FlowKoda's hash-chained audit trail integrity.",
                scope=ToolScope.READ,
                parameters_schema={"type": "object", "properties": {}},
                handler=_verify,
            ),
        ]

    def supported_proposals(self) -> list[ProposalActionSpec]:
        return [
            ProposalActionSpec(
                target_agent=self.agent_id,
                action_type="flowkoda.record_approval",
                description="Forward authenticated owner HITL decision to FlowKoda.",
                default_risk=RiskLevel.HIGH,
                required_fields=("workflow", "key", "action"),
            ),
            ProposalActionSpec(
                target_agent=self.agent_id,
                action_type="flowkoda.submit_workflow",
                description="Submit a new FlowKoda workflow run after owner approval.",
                default_risk=RiskLevel.MEDIUM,
                required_fields=("workflow", "key", "payload"),
            ),
        ]

    async def execute_approved_proposal(
        self,
        proposal: ProposalRecord,
        actor: OwnerIdentity,
    ) -> ExecutionResult:
        """Execute an owner-approved FlowKoda action preserving owner identity & via:koda."""
        own_client = self._external_client is None
        client = self._client()
        headers = self._headers()
        headers["Idempotency-Key"] = proposal.idempotency_key
        try:
            if proposal.action_type == "flowkoda.record_approval":
                wf = str(proposal.payload["workflow"])
                key = str(proposal.payload["key"])
                body = {
                    "action": str(proposal.payload["action"]),
                    "by": actor.owner_id,
                    "comment": str(proposal.payload.get("comment", "")),
                    "metadata": {"via": actor.via, "channel": actor.channel},
                }
                resp = await client.post(
                    f"{self.WORKFLOWS_PATH}/{wf}/{key}/approve",
                    headers=headers,
                    json=body,
                )
                resp.raise_for_status()
                data = resp.json() if resp.content else {}
                return ExecutionResult(
                    succeeded=True,
                    summary=f"Recorded {body['action']} on {wf}/{key} by {actor.owner_id}",
                    data=data if isinstance(data, dict) else {"response": data},
                )
            if proposal.action_type == "flowkoda.submit_workflow":
                wf = str(proposal.payload["workflow"])
                key = str(proposal.payload["key"])
                body = {
                    "key": key,
                    "payload": proposal.payload["payload"],
                    "submitted_by": actor.owner_id,
                    "metadata": {"via": actor.via, "channel": actor.channel},
                }
                resp = await client.post(
                    f"{self.WORKFLOWS_PATH}/{wf}/run",
                    headers=headers,
                    json=body,
                )
                resp.raise_for_status()
                data = resp.json() if resp.content else {}
                return ExecutionResult(
                    succeeded=True,
                    summary=f"Submitted FlowKoda workflow {wf}/{key}",
                    data=data if isinstance(data, dict) else {"response": data},
                )
            return ExecutionResult(
                succeeded=False,
                summary=f"Unsupported FlowKoda action: {proposal.action_type}",
                error="unsupported_action",
            )
        except httpx.HTTPStatusError as exc:
            detail = exc.response.text
            try:
                body_json = exc.response.json()
                if isinstance(body_json, dict) and body_json.get("detail"):
                    detail = str(body_json["detail"])
            except ValueError:
                pass
            msg = f"HTTP {exc.response.status_code}: {detail}"
            return ExecutionResult(
                succeeded=False,
                summary=f"FlowKoda execution failed: {msg}",
                error=msg,
            )
        except Exception as exc:
            return ExecutionResult(
                succeeded=False,
                summary=f"FlowKoda execution failed: {exc}",
                error=str(exc),
            )
        finally:
            if own_client:
                await client.aclose()
