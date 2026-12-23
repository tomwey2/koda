"""AgentConnector protocol and LLM-safe read-only tool registry."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel

from koda.domain.models import (
    AgentHealth,
    AgentSnapshot,
    OwnerIdentity,
    ProposalRecord,
    RiskLevel,
    ToolScope,
)


class SecurityViolationError(RuntimeError):
    """Raised when code attempts to violate Koda's Golden Boundary or HITL gate."""


class ExecutionResult(BaseModel):
    """Outcome of executing an owner-approved proposal on a downstream agent."""

    succeeded: bool
    summary: str
    data: dict[str, Any] = {}
    error: str | None = None


@dataclass(frozen=True)
class ToolSpec:
    """Metadata and async handler for a connector tool."""

    name: str
    description: str
    scope: ToolScope
    parameters_schema: dict[str, Any]
    handler: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


@dataclass(frozen=True)
class ProposalActionSpec:
    """Registered schema for a human-approved mutating action."""

    target_agent: str
    action_type: str
    description: str
    default_risk: RiskLevel
    required_fields: tuple[str, ...] = field(default_factory=tuple)
    parameters_schema: dict[str, Any] = field(default_factory=dict)


class AgentConnector(Protocol):
    """Uniform port implemented by CleanKoda, FlowKoda, and future connectors."""

    agent_id: str

    async def health(self) -> AgentHealth: ...

    async def snapshot(self) -> AgentSnapshot: ...

    def read_tools(self) -> list[ToolSpec]: ...

    def supported_proposals(self) -> list[ProposalActionSpec]: ...

    async def execute_approved_proposal(
        self,
        proposal: ProposalRecord,
        actor: OwnerIdentity,
    ) -> ExecutionResult: ...


@runtime_checkable
class DynamicCapabilityConnector(Protocol):
    """Optional mixin for connectors that discover tools/actions dynamically (e.g. via MCP)."""

    async def refresh_capabilities(self) -> bool: ...


class SafeToolRegistry:
    """LLM-facing tool registry enforcing the Observe -> Evaluate -> Propose boundary.

    Only ToolScope.READ tools and Koda's built-in `create_action_proposal` tool
    can ever be registered here. Mutating execution tools are strictly forbidden.
    """

    CREATE_PROPOSAL_TOOL_NAME = "create_action_proposal"

    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}
        self._tool_owners: dict[str, str] = {}
        self._proposal_specs: dict[tuple[str, str], ProposalActionSpec] = {}

    def register_tool(self, tool: ToolSpec, *, owner_agent: str | None = None) -> None:
        """Register a tool for LLM use; rejects any non-READ tool."""
        if tool.scope is not ToolScope.READ and not (
            tool.name == self.CREATE_PROPOSAL_TOOL_NAME and tool.scope is ToolScope.PROPOSE_ONLY
        ):
            raise SecurityViolationError(
                f"Refusing to expose non-READ tool {tool.name!r} (scope={tool.scope.value}) to LLM"
            )
        self._tools[tool.name] = tool
        if owner_agent is not None:
            self._tool_owners[tool.name] = owner_agent

    def register_connector(self, connector: AgentConnector) -> None:
        """Register (or refresh) all READ tools and supported proposal specs from a connector."""
        agent_id = connector.agent_id
        stale_tools = [name for name, owner in self._tool_owners.items() if owner == agent_id]
        for name in stale_tools:
            self._tools.pop(name, None)
            self._tool_owners.pop(name, None)

        stale_specs = [key for key in self._proposal_specs if key[0] == agent_id]
        for key in stale_specs:
            self._proposal_specs.pop(key, None)

        for tool in connector.read_tools():
            self.register_tool(tool, owner_agent=agent_id)
        for spec in connector.supported_proposals():
            self._proposal_specs[(spec.target_agent, spec.action_type)] = spec

    def list_tools(self) -> list[ToolSpec]:
        return list(self._tools.values())

    def list_proposal_specs(self) -> list[ProposalActionSpec]:
        return list(self._proposal_specs.values())

    def get_tool(self, name: str) -> ToolSpec | None:
        return self._tools.get(name)

    def validate_proposal_spec(
        self,
        target_agent: str,
        action_type: str,
        payload: dict[str, Any],
    ) -> ProposalActionSpec:
        """Validate that a drafted proposal matches a registered action spec."""
        spec = self._proposal_specs.get((target_agent, action_type))
        if spec is None:
            supported = [
                f"(target_agent={s.target_agent!r}, action_type={s.action_type!r}, "
                f"required_payload_fields={list(s.required_fields)})"
                for s in self._proposal_specs.values()
            ]
            raise ValueError(
                f"Unsupported proposal action ({target_agent!r}, {action_type!r}). "
                f"Supported actions: {', '.join(supported)}"
            )
        missing = [field for field in spec.required_fields if field not in payload]
        if missing:
            raise ValueError(
                f"Proposal payload for {action_type!r} missing required fields: {missing}. "
                f"Required fields: {list(spec.required_fields)}"
            )
        return spec

    async def invoke(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        tool = self._tools.get(name)
        if tool is None:
            raise KeyError(f"Unknown LLM tool: {name!r}")
        if tool.scope is ToolScope.EXECUTE_APPROVED:
            raise SecurityViolationError(
                f"Direct LLM invocation of EXECUTE_APPROVED tool {name!r} is forbidden"
            )
        return await tool.handler(arguments)
