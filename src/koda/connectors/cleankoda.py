"""CleanKoda HTTP + Resumable SSE adapter (cleankoda --serve)."""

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
    """Adapter speaking HTTP + Resumable SSE to `cleankoda --serve`.

    Route paths are isolated as constants so they can be verified 1:1 against
    the live CleanKoda gateway contract without touching Koda Core.
    """

    agent_id = "cleankoda"

    HEALTH_PATH = "/health"
    TASKS_PATH = "/api/v1/tasks"
    EVENTS_PATH = "/api/v1/events"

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
                return AgentHealth(
                    agent_id=self.agent_id,
                    reachable=True,
                    status="ok",
                    detail="CleanKoda gateway reachable",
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

    async def list_tasks(self) -> dict[str, Any]:
        own_client = self._external_client is None
        client = self._client()
        try:
            resp = await client.get(self.TASKS_PATH, headers=self._headers())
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

    async def snapshot(self) -> AgentSnapshot:
        agent_health = await self.health()
        summary: dict[str, Any] = {"tasks": []}
        if agent_health.reachable:
            summary = await self.list_tasks()
        return AgentSnapshot(
            agent_id=self.agent_id,
            health=agent_health,
            summary=summary,
            updated_at=utc_now(),
        )

    async def stream_events(
        self,
        *,
        last_event_id: str | None = None,
    ) -> AsyncIterator[tuple[str | None, str, dict[str, Any]]]:
        """Connect to CleanKoda's resumable SSE endpoint yielding (id, event, data)."""
        headers = self._headers(last_event_id=last_event_id)
        headers["Accept"] = "text/event-stream"
        own_client = self._external_client is None
        client = self._client()
        try:
            async with aconnect_sse(
                client,
                "GET",
                self.EVENTS_PATH,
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

        return [
            ToolSpec(
                name="cleankoda.health",
                description="Check CleanKoda Control-Plane Gateway health and reachability.",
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
                description="Inspect a specific CleanKoda coding task by task_id.",
                scope=ToolScope.READ,
                parameters_schema={
                    "type": "object",
                    "properties": {"task_id": {"type": "string"}},
                    "required": ["task_id"],
                },
                handler=_get_task,
            ),
        ]

    def supported_proposals(self) -> list[ProposalActionSpec]:
        return [
            ProposalActionSpec(
                target_agent=self.agent_id,
                action_type="cleankoda.create_task",
                description="Dispatch a scoped coding task to CleanKoda after owner approval.",
                default_risk=RiskLevel.MEDIUM,
                required_fields=("repo", "goal"),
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
        """Execute an owner-approved CleanKoda proposal with idempotency header."""
        own_client = self._external_client is None
        client = self._client()
        headers = self._headers()
        headers["Idempotency-Key"] = proposal.idempotency_key
        try:
            if proposal.action_type == "cleankoda.create_task":
                body = {
                    **proposal.payload,
                    "requested_by": actor.owner_id,
                    "via": actor.via,
                }
                resp = await client.post(self.TASKS_PATH, headers=headers, json=body)
                resp.raise_for_status()
                data = resp.json() if resp.content else {}
                return ExecutionResult(
                    succeeded=True,
                    summary="Dispatched CleanKoda coding task",
                    data=data if isinstance(data, dict) else {"response": data},
                )
            if proposal.action_type == "cleankoda.cancel_task":
                task_id = str(proposal.payload["task_id"])
                resp = await client.post(
                    f"{self.TASKS_PATH}/{task_id}/cancel",
                    headers=headers,
                    json={"requested_by": actor.owner_id, "via": actor.via},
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
