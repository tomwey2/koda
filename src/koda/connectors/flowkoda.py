"""FlowKoda hybrid REST (observer) + Scoped MCP (dynamic worker) connector."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx

from koda.connectors.base import ExecutionResult, ProposalActionSpec, ToolSpec
from koda.connectors.mcp_client import McpHttpClient, McpHttpError, McpToolDefinition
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

# Fields strictly populated by Koda's ProposalExecutor from OwnerIdentity & proposal metadata.
# They are excluded from LLM-supplied proposal schemas and overwritten at execution time so
# an LLM can never spoof human approver identities or idempotency keys.
SERVER_INJECTED_ACTION_FIELDS: frozenset[str] = frozenset(
    {
        "by",
        "submitted_by",
        "via",
        "channel",
        "idempotency_key",
    }
)


@dataclass(frozen=True)
class _McpActionRoute:
    endpoint_path: str
    tool_name: str
    schema_properties: frozenset[str]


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


def _sanitize_proposal_schema(
    input_schema: dict[str, Any],
) -> tuple[dict[str, Any], tuple[str, ...]]:
    """Strip Koda-injected identity fields from an MCP action's input schema."""
    raw_props = input_schema.get("properties")
    props: dict[str, Any] = (
        {str(k): v for k, v in raw_props.items() if str(k) not in SERVER_INJECTED_ACTION_FIELDS}
        if isinstance(raw_props, dict)
        else {}
    )
    raw_required = input_schema.get("required")
    required = tuple(
        str(field)
        for field in (raw_required if isinstance(raw_required, list) else [])
        if str(field) not in SERVER_INJECTED_ACTION_FIELDS
    )
    cleaned: dict[str, Any] = {"type": "object", "properties": props}
    if required:
        cleaned["required"] = list(required)
    return cleaned, required


class FlowKodaConnector:
    """Hybrid adapter for FlowKoda business-workflow observation, MCP discovery, and HITL proxy.

    - Deterministic observer path (`health`, `snapshot`) uses stateless REST routes.
    - Worker LLM path (`read_tools`, `supported_proposals`, `execute_approved_proposal`) can
      dynamically discover tools from FlowKoda's scoped Streamable HTTP MCP endpoints
      (`/mcp/read`, `/mcp/submit`, `/mcp/hitl`), while strictly preserving Koda's
      `Observe -> Evaluate -> Propose` security boundary and falling back cleanly to REST.
    """

    agent_id = "flowkoda"

    HEALTH_PATH = "/health"
    WORKFLOWS_PATH = "/api/v1/workflows"
    APPROVALS_PATH = "/api/v1/approvals/pending"
    AUDIT_VERIFY_PATH = "/api/v1/audit/verify"

    MCP_READ_PATH = "/mcp/read"
    MCP_SUBMIT_PATH = "/mcp/submit"
    MCP_HITL_PATH = "/mcp/hitl"

    def __init__(
        self,
        base_url: str,
        *,
        api_token: str = "",
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 10.0,
        use_mcp_discovery: bool = True,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_token = api_token
        self._external_client = client
        self._timeout = timeout_seconds
        self._use_mcp_discovery = use_mcp_discovery

        self._discovered_read_tools: list[ToolSpec] | None = None
        self._discovered_proposals: list[ProposalActionSpec] | None = None
        self._mcp_action_routes: dict[str, _McpActionRoute] = {}

    @property
    def mcp_discovered(self) -> bool:
        """Return True when live MCP tool discovery has succeeded."""
        return self._discovered_read_tools is not None

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self._api_token:
            headers["Authorization"] = f"Bearer {self._api_token}"
        return headers

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        return httpx.AsyncClient(base_url=self._base_url, timeout=self._timeout)

    def _mcp_client(self, endpoint_path: str) -> McpHttpClient:
        return McpHttpClient(
            self._base_url,
            endpoint_path,
            api_token=self._api_token,
            client=self._external_client,
            timeout_seconds=self._timeout,
        )

    async def refresh_capabilities(self) -> bool:
        """Dynamically discover READ tools and HITL-gated action specs via FlowKoda's scoped MCP.

        Returns True when MCP discovery succeeded, or False when falling back to static REST
        capabilities (for example when FlowKoda is offline or running a REST-only facade).
        """
        if not self._use_mcp_discovery:
            return False

        read_client = self._mcp_client(self.MCP_READ_PATH)
        try:
            mcp_read_defs = await read_client.list_tools()
        except McpHttpError:
            return False

        discovered_read: list[ToolSpec] = [
            self._build_mcp_read_tool_spec(tool_def) for tool_def in mcp_read_defs
        ]

        discovered_proposals: list[ProposalActionSpec] = []
        action_routes: dict[str, _McpActionRoute] = {}

        for endpoint_path in (self.MCP_SUBMIT_PATH, self.MCP_HITL_PATH):
            action_client = self._mcp_client(endpoint_path)
            try:
                mcp_action_defs = await action_client.list_tools()
            except McpHttpError:
                continue

            for tool_def in mcp_action_defs:
                action_type = f"{self.agent_id}.{tool_def.name}"
                cleaned_schema, required_fields = _sanitize_proposal_schema(tool_def.input_schema)
                # Fail-closed risk classification for dynamically discovered write tools
                risk = (
                    RiskLevel.HIGH
                    if (tool_def.destructive_hint or endpoint_path == self.MCP_HITL_PATH)
                    else RiskLevel.MEDIUM
                )
                discovered_proposals.append(
                    ProposalActionSpec(
                        target_agent=self.agent_id,
                        action_type=action_type,
                        description=tool_def.description
                        or f"Execute FlowKoda MCP action {tool_def.name!r} after owner approval.",
                        default_risk=risk,
                        required_fields=required_fields,
                        parameters_schema=cleaned_schema,
                    )
                )
                raw_props = tool_def.input_schema.get("properties")
                prop_names = (
                    frozenset(str(k) for k in raw_props)
                    if isinstance(raw_props, dict)
                    else frozenset()
                )
                action_routes[action_type] = _McpActionRoute(
                    endpoint_path=endpoint_path,
                    tool_name=tool_def.name,
                    schema_properties=prop_names,
                )

        self._discovered_read_tools = discovered_read
        if discovered_proposals:
            self._discovered_proposals = discovered_proposals
            self._mcp_action_routes = action_routes
        return True

    def _build_mcp_read_tool_spec(self, tool_def: McpToolDefinition) -> ToolSpec:
        tool_name = tool_def.name

        async def _invoke_mcp_read(args: dict[str, Any]) -> dict[str, Any]:
            mcp = self._mcp_client(self.MCP_READ_PATH)
            try:
                raw = await mcp.call_tool(tool_name, args)
                cleaned = strip_untrusted_fields(raw)
                return cleaned if isinstance(cleaned, dict) else {"items": cleaned}
            except Exception as exc:
                return {"error": str(exc), "degraded": True}

        return ToolSpec(
            name=f"{self.agent_id}.{tool_name}",
            description=tool_def.description or f"Read-only FlowKoda MCP tool {tool_name!r}.",
            scope=ToolScope.READ,
            parameters_schema=tool_def.input_schema,
            handler=_invoke_mcp_read,
        )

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
        if self._discovered_read_tools is not None:
            return list(self._discovered_read_tools)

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
        if self._discovered_proposals is not None:
            return list(self._discovered_proposals)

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

    async def _execute_via_mcp(
        self,
        route: _McpActionRoute,
        proposal: ProposalRecord,
        actor: OwnerIdentity,
    ) -> ExecutionResult:
        arguments: dict[str, Any] = {
            str(k): v
            for k, v in proposal.payload.items()
            if str(k) not in SERVER_INJECTED_ACTION_FIELDS
        }
        if "by" in route.schema_properties or route.endpoint_path == self.MCP_HITL_PATH:
            arguments["by"] = actor.owner_id
        if "submitted_by" in route.schema_properties:
            arguments["submitted_by"] = actor.owner_id
        if "via" in route.schema_properties:
            arguments["via"] = actor.via
        if "channel" in route.schema_properties:
            arguments["channel"] = actor.channel
        if "idempotency_key" in route.schema_properties:
            arguments["idempotency_key"] = proposal.idempotency_key

        mcp = self._mcp_client(route.endpoint_path)
        try:
            data = await mcp.call_tool(
                route.tool_name,
                arguments,
                idempotency_key=proposal.idempotency_key,
            )
            return ExecutionResult(
                succeeded=True,
                summary=f"Executed FlowKoda MCP action {route.tool_name} by {actor.owner_id}",
                data=data,
            )
        except Exception as exc:
            return ExecutionResult(
                succeeded=False,
                summary=f"FlowKoda MCP execution failed: {exc}",
                error=str(exc),
            )

    async def execute_approved_proposal(
        self,
        proposal: ProposalRecord,
        actor: OwnerIdentity,
    ) -> ExecutionResult:
        """Execute an owner-approved FlowKoda action preserving owner identity & via:koda."""
        mcp_route = self._mcp_action_routes.get(proposal.action_type)
        if mcp_route is not None:
            return await self._execute_via_mcp(mcp_route, proposal, actor)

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
