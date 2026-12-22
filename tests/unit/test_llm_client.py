"""Offline unit tests for LiteLLMClient, tool-call assembly, and multi-turn worker roundtrip."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest

from koda.config import KodaSettings
from koda.connectors.flowkoda import FlowKodaConnector
from koda.domain.models import CommandEnvelope, CommandType, RunRecord, RunStatus, SessionRecord
from koda.llm.client import (
    DeterministicMockLLMClient,
    LiteLLMClient,
    LLMMessage,
    create_llm_client,
    encode_tool_name,
    resolve_litellm_model,
)
from koda.storage.repository import KodaRepository
from koda.streams.broker import InMemoryStreamBroker
from koda.streams.keys import COMMANDS_STREAM
from koda.worker.runner import KodaWorker


def test_resolve_litellm_model_and_factory() -> None:
    assert resolve_litellm_model("openai", "gpt-4o-mini") == "openai/gpt-4o-mini"
    assert resolve_litellm_model("anthropic", "claude-3-5-sonnet-latest") == (
        "anthropic/claude-3-5-sonnet-latest"
    )
    assert resolve_litellm_model("gemini", "gemini-2.5-flash") == "gemini/gemini-2.5-flash"
    assert resolve_litellm_model("google", "gemini-2.5-flash") == "gemini/gemini-2.5-flash"
    assert resolve_litellm_model("mistral", "mistral-large-latest") == (
        "mistral/mistral-large-latest"
    )
    assert resolve_litellm_model("ollama", "llama3.2") == "ollama/llama3.2"
    # Pre-prefixed models stay untouched
    assert resolve_litellm_model("anthropic", "anthropic/claude-sonnet-4") == (
        "anthropic/claude-sonnet-4"
    )

    assert encode_tool_name("flowkoda.list_pending_approvals") == "flowkoda__list_pending_approvals"

    # Explicit mock
    mock_client = create_llm_client(KodaSettings(llm_provider="mock", db_path=":memory:"))
    assert isinstance(mock_client, DeterministicMockLLMClient)

    # Real cloud provider without API key fails fast instead of silently mocking
    with pytest.raises(ValueError, match="KODA_LLM_API_KEY"):
        create_llm_client(
            KodaSettings(
                llm_provider="anthropic",
                llm_model="claude-3-5-sonnet-latest",
                llm_api_key="",  # type: ignore[arg-type]
                db_path=":memory:",
            )
        )

    # Real provider with API key returns LiteLLMClient (no base_url required!)
    real_client = create_llm_client(
        KodaSettings(
            llm_provider="gemini",
            llm_model="gemini-2.5-flash",
            llm_api_key="test-key",  # type: ignore[arg-type]
            db_path=":memory:",
        )
    )
    assert isinstance(real_client, LiteLLMClient)
    assert real_client.model_name == "gemini/gemini-2.5-flash"

    # Local Ollama works without API key
    local_client = create_llm_client(
        KodaSettings(
            llm_provider="ollama",
            llm_model="llama3.2",
            llm_api_key="",  # type: ignore[arg-type]
            db_path=":memory:",
        )
    )
    assert isinstance(local_client, LiteLLMClient)


async def test_litellm_client_streams_text_and_assembles_fragmented_tool_calls() -> None:
    captured_kwargs: list[dict[str, Any]] = []

    async def _fake_acompletion(**kwargs: Any) -> AsyncIterator[dict[str, Any]]:
        captured_kwargs.append(kwargs)

        async def _gen() -> AsyncIterator[dict[str, Any]]:
            yield {"choices": [{"delta": {"content": "Checking "}}]}
            yield {
                "choices": [
                    {
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": "call_abc123",
                                    "function": {
                                        "name": "flowkoda__get_workflow_status",
                                        "arguments": '{"workflow": "RmaClaim',
                                    },
                                }
                            ]
                        }
                    }
                ]
            }
            yield {
                "choices": [
                    {
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "function": {
                                        "arguments": 'Workflow", "key": "RMA-1"}',
                                    },
                                }
                            ]
                        }
                    }
                ]
            }

        return _gen()

    client = LiteLLMClient(
        provider="openai",
        model="gpt-4o-mini",
        api_key="sk-test",
        acompletion_fn=_fake_acompletion,
    )
    chunks = [
        chunk
        async for chunk in client.stream_chat(
            [LLMMessage(role="user", content="Check RMA-1")],
            tools=[
                {
                    "name": "flowkoda.get_workflow_status",
                    "description": "Inspect workflow",
                    "parameters": {"type": "object", "properties": {}},
                }
            ],
            max_tokens=256,
        )
    ]

    assert captured_kwargs[0]["model"] == "openai/gpt-4o-mini"
    assert captured_kwargs[0]["tools"][0]["function"]["name"] == "flowkoda__get_workflow_status"
    assert [c.text for c in chunks if c.text] == ["Checking "]
    tool_calls = [c.tool_call for c in chunks if c.tool_call is not None]
    assert len(tool_calls) == 1
    assert tool_calls[0].call_id == "call_abc123"
    assert tool_calls[0].name == "flowkoda.get_workflow_status"
    assert tool_calls[0].arguments == {"workflow": "RmaClaimWorkflow", "key": "RMA-1"}


async def test_worker_multiturn_tool_call_roundtrip_sends_assistant_and_tool_call_id() -> None:
    seen_turns: list[list[dict[str, Any]]] = []

    async def _fake_acompletion(**kwargs: Any) -> AsyncIterator[dict[str, Any]]:
        seen_turns.append(kwargs["messages"])
        turn_index = len(seen_turns)

        async def _gen() -> AsyncIterator[dict[str, Any]]:
            if turn_index == 1:
                yield {
                    "choices": [
                        {
                            "delta": {
                                "tool_calls": [
                                    {
                                        "index": 0,
                                        "id": "call_pending_1",
                                        "function": {
                                            "name": "flowkoda__list_pending_approvals",
                                            "arguments": "{}",
                                        },
                                    }
                                ]
                            }
                        }
                    ]
                }
            else:
                yield {"choices": [{"delta": {"content": "RMA-1 is waiting for approval."}}]}

        return _gen()

    fk_transport = httpx.MockTransport(
        lambda req: (
            httpx.Response(
                200,
                json={"items": [{"workflow": "RmaClaimWorkflow", "key": "RMA-1"}]},
            )
            if req.url.path == "/api/v1/approvals/pending"
            else httpx.Response(200, json={"status": "ok"})
        )
    )

    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    settings = KodaSettings(db_path=":memory:")
    try:
        async with httpx.AsyncClient(
            transport=fk_transport,
            base_url="http://flowkoda.test",
        ) as fk_http:
            worker = KodaWorker(
                settings=settings,
                repo=repo,
                broker=broker,
                llm_client=LiteLLMClient(
                    provider="anthropic",
                    model="claude-3-5-sonnet-latest",
                    api_key="sk-ant-test",
                    acompletion_fn=_fake_acompletion,
                ),
                connectors=[FlowKodaConnector("http://flowkoda.test", client=fk_http)],
            )
            await worker.initialize()

            session = SessionRecord(title="Live LLM Test")
            await repo.create_session(session)
            run = RunRecord(
                session_id=session.id,
                command_type=CommandType.CHAT_TURN,
                status=RunStatus.QUEUED,
                input_payload={"content": "Which approvals are pending?"},
            )
            await repo.create_run(run)
            cmd = CommandEnvelope(
                run_id=run.id,
                command_type=CommandType.CHAT_TURN,
                session_id=session.id,
                payload={"session_id": session.id, "content": "Which approvals are pending?"},
            )
            await broker.xadd(COMMANDS_STREAM, {"run_id": run.id, "payload": cmd.model_dump_json()})

            assert await worker.process_once(block_ms=50) == 1
            completed = await repo.get_run(run.id)
            assert completed is not None
            assert completed.status is RunStatus.COMPLETED
            assert completed.output_text == "RMA-1 is waiting for approval."

            # Verify second LLM turn received assistant(tool_calls) followed by tool(tool_call_id)
            assert len(seen_turns) == 2
            second_turn_msgs = seen_turns[1]
            assistant_msg = second_turn_msgs[-2]
            tool_msg = second_turn_msgs[-1]
            assert assistant_msg["role"] == "assistant"
            assert assistant_msg["tool_calls"][0]["id"] == "call_pending_1"
            assert (
                assistant_msg["tool_calls"][0]["function"]["name"]
                == "flowkoda__list_pending_approvals"
            )
            assert tool_msg["role"] == "tool"
            assert tool_msg["tool_call_id"] == "call_pending_1"
            assert "RMA-1" in tool_msg["content"]
    finally:
        await repo.close()


async def test_create_action_proposal_schema_exposes_supported_actions_and_normalizes() -> None:
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    worker = KodaWorker(
        settings=KodaSettings(db_path=":memory:"),
        repo=repo,
        broker=broker,
        llm_client=DeterministicMockLLMClient(),
        connectors=[FlowKodaConnector("http://flowkoda.test")],
    )
    try:
        tool = worker.tool_registry.get_tool("create_action_proposal")
        assert tool is not None
        props = tool.parameters_schema["properties"]
        assert props["target_agent"]["enum"] == ["flowkoda"]
        assert "flowkoda.record_approval" in props["action_type"]["enum"]
        assert "flowkoda.record_approval" in tool.description

        # Even if an LLM uses double-underscore syntax, it normalizes cleanly
        res = await worker.tool_registry.invoke(
            "create_action_proposal",
            {
                "target_agent": "flowkoda",
                "action_type": "flowkoda__record_approval",
                "title": "Approve RMA-KODA-WATCHDOG-1",
                "rationale": "Owner requested approval",
                "payload": {
                    "workflow": "RmaClaimWorkflow",
                    "key": "RMA-KODA-WATCHDOG-1",
                    "action": "APPROVED",
                },
            },
        )
        assert res["status"] == "PENDING"
    finally:
        await repo.close()
