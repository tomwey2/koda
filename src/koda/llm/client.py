"""Provider-agnostic LLM client protocol, budget guard, and adapters."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any, Protocol

import httpx

from koda.config import KodaSettings


class BudgetExceededError(RuntimeError):
    """Raised when a run exceeds its configured token, tool-step, or daily cost budget."""


@dataclass
class LLMMessage:
    """Provider-neutral conversation message."""

    role: str  # "system" | "user" | "assistant" | "tool"
    content: str
    tool_name: str | None = None


@dataclass
class LLMToolCall:
    """Structured tool invocation requested by an LLM."""

    name: str
    arguments: dict[str, Any]


@dataclass
class LLMChunk:
    """Streaming chunk yielded by an LLMClient."""

    text: str = ""
    tool_call: LLMToolCall | None = None
    usage_cost_usd: float = 0.0


class BudgetGuard:
    """Tracks daily spend and enforces per-run tool-step and token limits."""

    def __init__(
        self,
        *,
        max_tokens: int = 2048,
        max_tool_steps: int = 6,
        daily_budget_usd: float = 5.0,
    ) -> None:
        self.max_tokens = max_tokens
        self.max_tool_steps = max_tool_steps
        self.daily_budget_usd = daily_budget_usd
        self._daily_spent_usd = 0.0

    @property
    def daily_spent_usd(self) -> float:
        return self._daily_spent_usd

    def check_tool_step(self, step: int) -> None:
        if step > self.max_tool_steps:
            raise BudgetExceededError(f"Tool step limit exceeded ({step} > {self.max_tool_steps})")

    def record_spend(self, cost_usd: float) -> None:
        self._daily_spent_usd += max(0.0, cost_usd)
        if self._daily_spent_usd > self.daily_budget_usd:
            raise BudgetExceededError(
                f"Daily LLM budget exceeded (${self._daily_spent_usd:.4f} > "
                f"${self.daily_budget_usd:.2f})"
            )


class LLMClient(Protocol):
    """Provider-agnostic streaming LLM protocol."""

    def stream_chat(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncIterator[LLMChunk]: ...


class DeterministicMockLLMClient:
    """Offline deterministic mock LLM for local dev and automated tests."""

    def __init__(self, *, token_delay_s: float = 0.0) -> None:
        self._token_delay_s = token_delay_s

    async def stream_chat(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncIterator[LLMChunk]:
        _ = max_tokens
        last_user = next(
            (m.content for m in reversed(messages) if m.role == "user"),
            "",
        )
        has_tool_result = any(m.role == "tool" for m in messages)
        tool_names = {str(t.get("name", "")) for t in tools}

        if not has_tool_result:
            lower = last_user.lower()
            if "cleankoda" in lower and "cleankoda.list_tasks" in tool_names:
                yield LLMChunk(tool_call=LLMToolCall(name="cleankoda.list_tasks", arguments={}))
                return
            if "flowkoda" in lower and "flowkoda.list_pending_approvals" in tool_names:
                yield LLMChunk(
                    tool_call=LLMToolCall(
                        name="flowkoda.list_pending_approvals",
                        arguments={},
                    )
                )
                return

        if has_tool_result:
            tool_obs = next(
                (m.content for m in reversed(messages) if m.role == "tool"),
                "{}",
            )
            reply = f"Koda status summary based on live read-only check: {tool_obs}"
        else:
            reply = (
                f"Koda (offline mock) received your message: {last_user}. "
                "Read-only monitoring is active and all mutations require HITL approval."
            )

        words = reply.split(" ")
        for idx, word in enumerate(words):
            if self._token_delay_s > 0:
                await asyncio.sleep(self._token_delay_s)
            suffix = " " if idx < len(words) - 1 else ""
            yield LLMChunk(text=f"{word}{suffix}", usage_cost_usd=0.0001)


class OpenAICompatibleLLMClient:
    """Streaming client for OpenAI-compatible APIs (OpenAI, LiteLLM, Ollama, Gemini compat)."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        timeout_seconds: float = 60.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._model = model
        self._timeout = timeout_seconds

    async def stream_chat(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncIterator[LLMChunk]:
        headers = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"

        payload: dict[str, Any] = {
            "model": self._model,
            "max_tokens": max_tokens,
            "stream": True,
            "messages": [{"role": m.role, "content": m.content} for m in messages],
        }
        if tools:
            payload["tools"] = [
                {
                    "type": "function",
                    "function": {
                        "name": t["name"],
                        "description": t.get("description", ""),
                        "parameters": t.get("parameters", {"type": "object", "properties": {}}),
                    },
                }
                for t in tools
            ]

        async with (
            httpx.AsyncClient(base_url=self._base_url, timeout=self._timeout) as client,
            client.stream("POST", "/chat/completions", headers=headers, json=payload) as resp,
        ):
            resp.raise_for_status()
            async for line in resp.aiter_lines():
                if not line.startswith("data:"):
                    continue
                raw = line.removeprefix("data:").strip()
                if not raw or raw == "[DONE]":
                    continue
                chunk_data = json.loads(raw)
                choices = chunk_data.get("choices") or []
                if not choices:
                    continue
                delta = choices[0].get("delta") or {}
                content = delta.get("content")
                if isinstance(content, str) and content:
                    yield LLMChunk(text=content)


def create_llm_client(settings: KodaSettings) -> LLMClient:
    """Instantiate the configured provider-agnostic LLM client."""
    if settings.llm_provider == "mock" or not settings.llm_base_url:
        return DeterministicMockLLMClient()
    return OpenAICompatibleLLMClient(
        base_url=settings.llm_base_url,
        api_key=settings.llm_api_key.get_secret_value(),
        model=settings.llm_model,
    )
