"""CleanKoda HTTP + Resumable SSE adapter aligned 1:1 with `cleankoda --serve`."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
from httpx_sse import aconnect_sse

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


class CleanKodaConnector:
    """Adapter speaking HTTP + per-task Resumable SSE to `cleankoda --serve`.

    Matches `cleankoda/src/cleankoda/control_plane/api/app.py`:
    - GET  /health
    - GET  /api/v1/tasks
    - GET  /api/v1/tasks/{task_id}
    - GET  /api/v1/tasks/{task_id}/stream (Resumable SSE via Last-Event-ID / ?after_seq)
    - POST /api/v1/tasks (202 Accepted, HITL proposal execution only)
    - POST /api/v1/tasks/{task_id}/cancel (HITL proposal execution only)
    - GET  /api/v1/pool
    - GET  /api/v1/audit
    """

    agent_id = "cleankoda"

    HEALTH_PATH = "/health"
    TASKS_PATH = "/api/v1/tasks"
    POOL_PATH = "/api/v1/pool"
    AUDIT_PATH = "/api/v1/audit"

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

    def _headers(self, *, last_event_id: str | None = None) -> dict[str, str]:
        headers: dict[str, str] = {"Accept": "application/json"}
        if self._api_token:
            headers["Authorization"] = f"Bearer {self._api_token}"
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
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
                detail = "CleanKoda gateway reachable"
                try:
                    data = resp.json()
                    if isinstance(data, dict):
                        isolation = data.get("isolation_level")
                        backend = data.get("backend")
                        if isolation and backend:
                            detail = f"Online ({isolation}, {backend})"
                        elif isolation:
                            detail = f"Online ({isolation})"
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

    async def list_tasks(self, *, limit: int = 50) -> dict[str, Any]:
        own_client = self._external_client is None
        client = self._client()
        try:
            resp = await client.get(
                self.TASKS_PATH,
                params={"limit": limit},
                headers=self._headers(),
            )
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload, list):
                return {"tasks": payload}
            if isinstance(payload, dict):
                return payload
            return {"tasks": []}
        except Exception as exc:
            return {"tasks": [], "error": str(exc), "degraded": True}
        finally:
            if own_client:
                await client.aclose()

    async def get_task(self, task_id: str) -> dict[str, Any]:
        own_client = self._external_client is None
        client = self._client()
        try:
            resp = await client.get(f"{self.TASKS_PATH}/{task_id}", headers=self._headers())
            resp.raise_for_status()
            data = resp.json()
            return data if isinstance(data, dict) else {"task": data}
        except Exception as exc:
            return {"task_id": task_id, "error": str(exc), "degraded": True}
        finally:
            if own_client:
                await client.aclose()

    async def get_pool_stats(self) -> dict[str, Any]:
        own_client = self._external_client is None
        client = self._client()
        try:
            resp = await client.get(self.POOL_PATH, headers=self._headers())
            resp.raise_for_status()
            data = resp.json()
            return data if isinstance(data, dict) else {"pool": data}
        except Exception as exc:
            return {"error": str(exc), "degraded": True}
        finally:
            if own_client:
                await client.aclose()

    async def list_audit_entries(self, *, limit: int = 50) -> dict[str, Any]:
        own_client = self._external_client is None
        client = self._client()
        try:
            resp = await client.get(
                self.AUDIT_PATH,
                params={"limit": limit},
                headers=self._headers(),
            )
            resp.raise_for_status()
            data = resp.json()
            if isinstance(data, list):
                return {"entries": data}
            return data if isinstance(data, dict) else {"entries": []}
        except Exception as exc:
            return {"entries": [], "error": str(exc), "degraded": True}
        finally:
            if own_client:
                await client.aclose()

    async def snapshot(self) -> AgentSnapshot:
        agent_health = await self.health()
        summary: dict[str, Any] = {
            "tasks": [],
            "pool": None,
            "policy_denials": 0,
        }
        if agent_health.reachable:
            tasks_data = await self.list_tasks(limit=25)
            pool_data = await self.get_pool_stats()
            audit_data = await self.list_audit_entries(limit=50)
            entries = audit_data.get("entries", [])
            denials = sum(
                1
                for entry in entries
                if isinstance(entry, dict) and str(entry.get("decision", "")).upper() == "DENY"
            )
            summary = {
                "tasks": tasks_data.get("tasks", []),
                "pool": None if pool_data.get("degraded") else pool_data,
                "policy_denials": denials,
            }
        return AgentSnapshot(
            agent_id=self.agent_id,
            health=agent_health,
            summary=summary,
            updated_at=utc_now(),
        )

    async def stream_task_events(
        self,
        task_id: str,
        *,
        last_event_id: str | None = None,
    ) -> AsyncIterator[tuple[str | None, str, dict[str, Any]]]:
        """Connect to CleanKoda's per-task resumable SSE stream (`/api/v1/tasks/{id}/stream`)."""
        headers = self._headers(last_event_id=last_event_id)
        headers["Accept"] = "text/event-stream"
        own_client = self._external_client is None
        client = self._client()
        try:
            async with aconnect_sse(
                client,
                "GET",
                f"{self.TASKS_PATH}/{task_id}/stream",
                headers=headers,
            ) as event_source:
                event_source.response.raise_for_status()
                async for sse in event_source.aiter_sse():
                    parsed: dict[str, Any]
                    try:
                        raw = json.loads(sse.data) if sse.data else {}
                        parsed = raw if isinstance(raw, dict) else {"value": raw}
                    except json.JSONDecodeError:
                        parsed = {"raw": sse.data}
                    yield (sse.id or None, sse.event or "message", parsed)
        finally:
            if own_client:
                await client.aclose()

    def read_tools(self) -> list[ToolSpec]:
        async def _health(_args: dict[str, Any]) -> dict[str, Any]:
            return (await self.health()).model_dump(mode="json")

        async def _list_tasks(_args: dict[str, Any]) -> dict[str, Any]:
            return await self.list_tasks()

        async def _get_task(args: dict[str, Any]) -> dict[str, Any]:
            return await self.get_task(str(args["task_id"]))

        async def _pool(_args: dict[str, Any]) -> dict[str, Any]:
            return await self.get_pool_stats()

        async def _audit(args: dict[str, Any]) -> dict[str, Any]:
            limit = int(args.get("limit", 50))
            return await self.list_audit_entries(limit=limit)

        return [
            ToolSpec(
                name="cleankoda.health",
                description="Check CleanKoda Control-Plane Gateway health, isolation & pool.",
                scope=ToolScope.READ,
                parameters_schema={"type": "object", "properties": {}},
                handler=_health,
            ),
            ToolSpec(
                name="cleankoda.list_tasks",
                description="List active and recent CleanKoda coding tasks.",
                scope=ToolScope.READ,
                parameters_schema={"type": "object", "properties": {}},
                handler=_list_tasks,
            ),
            ToolSpec(
                name="cleankoda.get_task",
                description=(
                    "Inspect a specific CleanKoda task including status, harvested files, and diff."
                ),
                scope=ToolScope.READ,
                parameters_schema={
                    "type": "object",
                    "properties": {"task_id": {"type": "string"}},
                    "required": ["task_id"],
                },
                handler=_get_task,
            ),
            ToolSpec(
                name="cleankoda.get_pool_stats",
                description="Inspect CleanKoda Warm Pool and sandbox lifecycle telemetry.",
                scope=ToolScope.READ,
                parameters_schema={"type": "object", "properties": {}},
                handler=_pool,
            ),
            ToolSpec(
                name="cleankoda.list_audit",
                description="List recent CleanKoda Policy Engine ALLOW/DENY audit entries.",
                scope=ToolScope.READ,
                parameters_schema={
                    "type": "object",
                    "properties": {"limit": {"type": "integer"}},
                },
                handler=_audit,
            ),
        ]

    def supported_proposals(self) -> list[ProposalActionSpec]:
        return [
            ProposalActionSpec(
                target_agent=self.agent_id,
                action_type="cleankoda.create_task",
                description="Submit a coding task to `POST /api/v1/tasks` after owner approval.",
                default_risk=RiskLevel.MEDIUM,
                required_fields=("prompt",),
            ),
            ProposalActionSpec(
                target_agent=self.agent_id,
                action_type="cleankoda.cancel_task",
                description="Cancel a running CleanKoda task after owner approval.",
                default_risk=RiskLevel.LOW,
                required_fields=("task_id",),
            ),
        ]

    async def execute_approved_proposal(
        self,
        proposal: ProposalRecord,
        actor: OwnerIdentity,
    ) -> ExecutionResult:
        """Execute an owner-approved CleanKoda proposal matching `TaskSubmitRequest`."""
        own_client = self._external_client is None
        client = self._client()
        headers = self._headers()
        headers["Idempotency-Key"] = proposal.idempotency_key
        try:
            if proposal.action_type == "cleankoda.create_task":
                body: dict[str, Any] = {
                    "prompt": str(proposal.payload["prompt"]),
                    "seed_files": dict(proposal.payload.get("seed_files", {})),
                }
                if proposal.payload.get("provider"):
                    body["provider"] = str(proposal.payload["provider"])
                if proposal.payload.get("model"):
                    body["model"] = str(proposal.payload["model"])
                if proposal.payload.get("max_tool_iterations") is not None:
                    body["max_tool_iterations"] = int(proposal.payload["max_tool_iterations"])
                resp = await client.post(self.TASKS_PATH, headers=headers, json=body)
                resp.raise_for_status()
                data = resp.json() if resp.content else {}
                return ExecutionResult(
                    succeeded=True,
                    summary=f"Submitted CleanKoda task (requested by {actor.owner_id})",
                    data=data if isinstance(data, dict) else {"response": data},
                )
            if proposal.action_type == "cleankoda.cancel_task":
                task_id = str(proposal.payload["task_id"])
                resp = await client.post(
                    f"{self.TASKS_PATH}/{task_id}/cancel",
                    headers=headers,
                )
                resp.raise_for_status()
                data = resp.json() if resp.content else {}
                return ExecutionResult(
                    succeeded=True,
                    summary=f"Cancelled CleanKoda task {task_id}",
                    data=data if isinstance(data, dict) else {"response": data},
                )
            return ExecutionResult(
                succeeded=False,
                summary=f"Unsupported CleanKoda action: {proposal.action_type}",
                error="unsupported_action",
            )
        except Exception as exc:
            return ExecutionResult(
                succeeded=False,
                summary=f"CleanKoda execution failed: {exc}",
                error=str(exc),
            )
        finally:
            if own_client:
                await client.aclose()
