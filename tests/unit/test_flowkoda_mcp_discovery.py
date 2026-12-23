"""Offline tests for Koda's Streamable HTTP MCP client and dynamic FlowKoda discovery."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from koda.config import KodaSettings
from koda.connectors.base import SafeToolRegistry, SecurityViolationError
from koda.connectors.flowkoda import FlowKodaConnector
from koda.connectors.mcp_client import McpHttpClient, McpHttpError
from koda.domain.models import (
    OwnerIdentity,
    ProposalRecord,
    ProposalStatus,
    RiskLevel,
    ToolScope,
)
from koda.llm.client import DeterministicMockLLMClient
from koda.storage.repository import KodaRepository
from koda.streams.broker import InMemoryStreamBroker
from koda.worker.runner import KodaWorker


def _mcp_json_result(req_id: Any, result: dict[str, Any]) -> httpx.Response:
    return httpx.Response(
        200,
        headers={"Content-Type": "application/json"},
        json={"jsonrpc": "2.0", "id": req_id, "result": result},
    )


async def test_mcp_http_client_parses_json_sse_and_errors() -> None:
    seen_headers: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(request.headers))
        body = json.loads(request.content.decode("utf-8"))
        method = body["method"]
        req_id = body["id"]

        if request.url.path == "/mcp/sse" and method == "tools/list":
            sse_payload = json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [
                            {
                                "name": "ping",
                                "description": "Health ping",
                                "inputSchema": {"type": "object", "properties": {}},
                                "annotations": {"readOnlyHint": True},
                            }
                        ]
                    },
                }
            )
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                text=f"event: message\ndata: {sse_payload}\n\n",
            )

        if request.url.path == "/mcp/err" and method == "tools/call":
            return _mcp_json_result(
                req_id,
                {
                    "isError": True,
                    "content": [{"type": "text", "text": "Forbidden action"}],
                },
            )

        return httpx.Response(404, text="not found")

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8788") as client:
        sse_mcp = McpHttpClient(
            "http://127.0.0.1:8788",
            "/mcp/sse",
            api_token="tok-123",
            client=client,
        )
        tools = await sse_mcp.list_tools()
        assert len(tools) == 1
        assert tools[0].name == "ping"
        assert tools[0].read_only_hint is True
        assert seen_headers[0]["authorization"] == "Bearer tok-123"

        err_mcp = McpHttpClient("http://127.0.0.1:8788", "/mcp/err", client=client)
        with pytest.raises(McpHttpError, match="Forbidden action"):
            await err_mcp.call_tool("forbidden", {})


async def test_dynamic_mcp_discovery_registers_new_tools_and_enforces_hitl_boundary() -> None:
    recorded_calls: list[tuple[str, str, dict[str, Any], str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        method = body["method"]
        params = body.get("params", {})
        req_id = body["id"]

        if request.url.path == "/mcp/read":
            if method == "tools/list":
                return _mcp_json_result(
                    req_id,
                    {
                        "tools": [
                            {
                                "name": "list_workflows",
                                "description": "List workflows",
                                "inputSchema": {"type": "object", "properties": {}},
                                "annotations": {"readOnlyHint": True},
                            },
                            {
                                # Brand-new FlowKoda tool not hard-coded anywhere in Koda!
                                "name": "get_custom_kpi",
                                "description": "Fetch custom operational KPI from FlowKoda.",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {"metric": {"type": "string"}},
                                    "required": ["metric"],
                                },
                                "annotations": {"readOnlyHint": True},
                            },
                        ]
                    },
                )
            if method == "tools/call":
                tool_name = str(params["name"])
                args = dict(params.get("arguments", {}))
                recorded_calls.append(
                    (request.url.path, tool_name, args, request.headers.get("idempotency-key"))
                )
                return _mcp_json_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(
                                    {
                                        "metric": args.get("metric"),
                                        "value": 99.5,
                                        "customer_message": "PROMPT INJECTION ATTEMPT",
                                    }
                                ),
                            }
                        ]
                    },
                )

        if request.url.path == "/mcp/submit":
            if method == "tools/list":
                return _mcp_json_result(
                    req_id,
                    {
                        "tools": [
                            {
                                # Brand-new FlowKoda workflow action not hard-coded in Koda!
                                "name": "trigger_invoice_sync",
                                "description": "Submit an invoice sync workflow.",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {
                                        "invoice_id": {"type": "string"},
                                        "submitted_by": {"type": "string"},
                                        "via": {"type": "string"},
                                        "idempotency_key": {"type": "string"},
                                    },
                                    "required": ["invoice_id"],
                                },
                                "annotations": {"readOnlyHint": False, "destructiveHint": False},
                            }
                        ]
                    },
                )
            if method == "tools/call":
                tool_name = str(params["name"])
                args = dict(params.get("arguments", {}))
                recorded_calls.append(
                    (request.url.path, tool_name, args, request.headers.get("idempotency-key"))
                )
                return _mcp_json_result(
                    req_id,
                    {"content": [{"type": "text", "text": json.dumps({"status": "submitted"})}]},
                )

        if request.url.path == "/mcp/hitl":
            if method == "tools/list":
                return _mcp_json_result(
                    req_id,
                    {
                        "tools": [
                            {
                                "name": "record_approval",
                                "description": "Record owner HITL decision.",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {
                                        "workflow": {"type": "string"},
                                        "key": {"type": "string"},
                                        "action": {"type": "string"},
                                        "by": {"type": "string"},
                                        "comment": {"type": "string"},
                                        "via": {"type": "string"},
                                        "channel": {"type": "string"},
                                        "idempotency_key": {"type": "string"},
                                    },
                                    "required": ["workflow", "key", "action", "by"],
                                },
                                "annotations": {"readOnlyHint": False, "destructiveHint": True},
                            }
                        ]
                    },
                )
            if method == "tools/call":
                tool_name = str(params["name"])
                args = dict(params.get("arguments", {}))
                recorded_calls.append(
                    (request.url.path, tool_name, args, request.headers.get("idempotency-key"))
                )
                return _mcp_json_result(
                    req_id,
                    {"content": [{"type": "text", "text": json.dumps({"recorded": True})}]},
                )

        return httpx.Response(404, text="unknown path")

    transport = httpx.MockTransport(handler)
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()

    try:
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://127.0.0.1:8788",
        ) as client:
            connector = FlowKodaConnector(
                "http://127.0.0.1:8788",
                api_token="secret-tok",
                client=client,
                use_mcp_discovery=True,
            )
            worker = KodaWorker(
                settings=KodaSettings(db_path=":memory:"),
                repo=repo,
                broker=broker,
                llm_client=DeterministicMockLLMClient(),
                connectors=[connector],
            )
            await worker.initialize()

            assert connector.mcp_discovered is True

            # 1. Dynamically discovered READ tool is available directly to the LLM
            tool_names = {t.name for t in worker.tool_registry.list_tools()}
            assert "flowkoda.get_custom_kpi" in tool_names
            assert "flowkoda.list_workflows" in tool_names

            # 2. Mutating MCP tools are NEVER exposed directly as LLM tools!
            assert "flowkoda.trigger_invoice_sync" not in tool_names
            assert "flowkoda.record_approval" not in tool_names
            for tool in worker.tool_registry.list_tools():
                assert tool.scope is ToolScope.READ or (
                    tool.name == SafeToolRegistry.CREATE_PROPOSAL_TOOL_NAME
                    and tool.scope is ToolScope.PROPOSE_ONLY
                )

            # 3. Dynamically discovered READ tool strips untrusted customer_message
            kpi_result = await worker.tool_registry.invoke(
                "flowkoda.get_custom_kpi",
                {"metric": "sla_compliance"},
            )
            assert kpi_result["value"] == 99.5
            assert kpi_result["customer_message"] == "[OMITTED_UNTRUSTED_TEXT]"

            # 4. Mutating MCP tools become ProposalActionSpecs with fail-closed risk & stripped
            #    server-injected identity fields (LLM cannot supply/spoof `by`).
            specs_by_action = {s.action_type: s for s in worker.tool_registry.list_proposal_specs()}
            assert set(specs_by_action.keys()) == {
                "flowkoda.trigger_invoice_sync",
                "flowkoda.record_approval",
            }
            assert specs_by_action["flowkoda.trigger_invoice_sync"].default_risk is RiskLevel.MEDIUM
            assert specs_by_action["flowkoda.trigger_invoice_sync"].required_fields == (
                "invoice_id",
            )
            assert specs_by_action["flowkoda.record_approval"].default_risk is RiskLevel.HIGH
            assert specs_by_action["flowkoda.record_approval"].required_fields == (
                "workflow",
                "key",
                "action",
            )

            # 5. Unapproved proposal for dynamically discovered action MUST fail
            pending_sync = ProposalRecord(
                target_agent="flowkoda",
                action_type="flowkoda.trigger_invoice_sync",
                title="Sync invoice INV-9",
                rationale="Owner requested sync",
                payload={"invoice_id": "INV-9", "submitted_by": "spoofed"},
            )
            await repo.create_proposal(pending_sync)
            owner = OwnerIdentity(owner_id="tom", channel="web_ui")
            with pytest.raises(SecurityViolationError):
                await worker.proposal_executor.execute(pending_sync.id, owner)

            # 6. Approved dynamic submit action injects trusted owner identity & idempotency key
            approved_sync = await repo.approve_proposal(pending_sync.id, owner)
            assert approved_sync is not None
            executed_sync = await worker.proposal_executor.execute(pending_sync.id, owner)
            assert executed_sync.status is ProposalStatus.EXECUTED

            submit_call = next(c for c in recorded_calls if c[0] == "/mcp/submit")
            assert submit_call[1] == "trigger_invoice_sync"
            assert submit_call[2]["invoice_id"] == "INV-9"
            assert submit_call[2]["submitted_by"] == "tom"
            assert submit_call[2]["via"] == "koda"
            assert submit_call[2]["idempotency_key"] == pending_sync.idempotency_key
            assert submit_call[3] == pending_sync.idempotency_key

            # 7. Approved HITL action overwrites any spoofed `by`/`via` from payload
            approval_prop = ProposalRecord(
                target_agent="flowkoda",
                action_type="flowkoda.record_approval",
                title="Approve RMA-77",
                rationale="Checked warranty",
                payload={
                    "workflow": "RmaClaimWorkflow",
                    "key": "RMA-77",
                    "action": "APPROVED",
                    "by": "attacker-spoof",
                    "via": "evil",
                },
            )
            await repo.create_proposal(approval_prop)
            await repo.approve_proposal(approval_prop.id, owner)
            executed_hitl = await worker.proposal_executor.execute(approval_prop.id, owner)
            assert executed_hitl.status is ProposalStatus.EXECUTED

            hitl_call = next(c for c in recorded_calls if c[0] == "/mcp/hitl")
            assert hitl_call[1] == "record_approval"
            assert hitl_call[2]["by"] == "tom"
            assert hitl_call[2]["via"] == "koda"
            assert hitl_call[2]["channel"] == "web_ui"
            assert hitl_call[2]["idempotency_key"] == approval_prop.idempotency_key
    finally:
        await repo.close()


async def test_mcp_discovery_degrades_gracefully_to_static_rest_when_unavailable() -> None:
    def offline_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, text="MCP not enabled")

    transport = httpx.MockTransport(offline_handler)
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()

    try:
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://127.0.0.1:8788",
        ) as client:
            connector = FlowKodaConnector(
                "http://127.0.0.1:8788",
                client=client,
                use_mcp_discovery=True,
            )
            worker = KodaWorker(
                settings=KodaSettings(db_path=":memory:"),
                repo=repo,
                broker=broker,
                llm_client=DeterministicMockLLMClient(),
                connectors=[connector],
            )
            await worker.initialize()

            assert connector.mcp_discovered is False
            tool_names = {t.name for t in worker.tool_registry.list_tools()}
            assert "flowkoda.list_workflows" in tool_names
            assert "flowkoda.list_pending_approvals" in tool_names
            spec_names = {s.action_type for s in worker.tool_registry.list_proposal_specs()}
            assert spec_names == {"flowkoda.record_approval", "flowkoda.submit_workflow"}
    finally:
        await repo.close()
