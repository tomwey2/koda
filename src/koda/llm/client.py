"""Provider-agnostic LLM client protocol, LiteLLM adapter, and budget guard."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import uuid4

from koda.config import KodaSettings

_PROVIDER_PREFIX_MAP: dict[str, str] = {
    "openai": "openai",
    "anthropic": "anthropic",
    "claude": "anthropic",
    "gemini": "gemini",
    "google": "gemini",
    "mistral": "mistral",
    "openrouter": "openrouter",
    "ollama": "ollama",
    "openai_compatible": "openai",
    "custom": "openai",
}

_LOCAL_NO_KEY_PROVIDERS: frozenset[str] = frozenset({"ollama", "local", "vllm"})


class BudgetExceededError(RuntimeError):
    """Raised when a run exceeds its configured token, tool-step, or daily cost budget."""


@dataclass
class LLMToolCall:
    """Structured tool invocation requested by an LLM."""

    name: str
    arguments: dict[str, Any]
    call_id: str = field(default_factory=lambda: f"call_{uuid4().hex[:12]}")


@dataclass
class LLMMessage:
    """Provider-neutral conversation message supporting full tool-call roundtrips."""

    role: str  # "system" | "user" | "assistant" | "tool"
    content: str = ""
    tool_name: str | None = None
    tool_call_id: str | None = None
    tool_calls: list[LLMToolCall] = field(default_factory=list)


@dataclass
class LLMChunk:
    """Streaming chunk yielded by an LLMClient."""

    text: str = ""
    tool_call: LLMToolCall | None = None
    usage_cost_usd: float = 0.0


def encode_tool_name(name: str) -> str:
    """Encode dotted Koda tool names (`flowkoda.list_workflows`) to provider-safe identifiers."""
    return name.replace(".", "__")


def resolve_litellm_model(provider: str, model: str) -> str:
    """Build a LiteLLM `provider/model` string without double-prefixing."""
    clean_model = model.strip()
    if "/" in clean_model:
        return clean_model
    clean_provider = provider.strip().lower()
    prefix = _PROVIDER_PREFIX_MAP.get(clean_provider, clean_provider)
    return f"{prefix}/{clean_model}" if prefix else clean_model


def _format_messages_for_litellm(messages: list[LLMMessage]) -> list[dict[str, Any]]:
    formatted: list[dict[str, Any]] = []
    for msg in messages:
        if msg.role == "assistant" and msg.tool_calls:
            entry: dict[str, Any] = {
                "role": "assistant",
                "content": msg.content or None,
                "tool_calls": [
                    {
                        "id": tc.call_id,
                        "type": "function",
                        "function": {
                            "name": encode_tool_name(tc.name),
                            "arguments": json.dumps(tc.arguments),
                        },
                    }
                    for tc in msg.tool_calls
                ],
            }
            formatted.append(entry)
        elif msg.role == "tool":
            formatted.append(
                {
                    "role": "tool",
                    "tool_call_id": msg.tool_call_id or "call_unknown",
                    "name": encode_tool_name(msg.tool_name or "tool"),
                    "content": msg.content,
                }
            )
        else:
            formatted.append({"role": msg.role, "content": msg.content})
    return formatted


def _extract_attr(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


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


class LiteLLMClient:
    """Provider-agnostic streaming + tool-calling client powered by LiteLLM.

    Supports OpenAI, Anthropic, Google Gemini, Mistral, OpenRouter, Ollama, and
    custom OpenAI-compatible endpoints via `KODA_LLM_*` configuration.
    """

    def __init__(
        self,
        *,
        provider: str,
        model: str,
        api_key: str = "",
        base_url: str = "",
        timeout_seconds: float = 60.0,
        acompletion_fn: Callable[..., Any] | None = None,
    ) -> None:
        self._provider = provider.strip().lower()
        self._model = resolve_litellm_model(provider, model)
        self._api_key = api_key
        self._base_url = base_url.strip()
        self._timeout = timeout_seconds
        self._acompletion: Callable[..., Any] | None = acompletion_fn

    def _get_acompletion(self) -> Callable[..., Any]:
        if self._acompletion is not None:
            return self._acompletion
        os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
        import litellm

        fn: Callable[..., Any] = litellm.acompletion
        return fn

    @property
    def model_name(self) -> str:
        return self._model

    async def stream_chat(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[dict[str, Any]],
        max_tokens: int,
    ) -> AsyncIterator[LLMChunk]:
        encoded_to_original: dict[str, str] = {}
        formatted_tools: list[dict[str, Any]] = []
        for t in tools:
            orig_name = str(t["name"])
            enc_name = encode_tool_name(orig_name)
            encoded_to_original[enc_name] = orig_name
            formatted_tools.append(
                {
                    "type": "function",
                    "function": {
                        "name": enc_name,
                        "description": str(t.get("description", "")),
                        "parameters": t.get(
                            "parameters",
                            {"type": "object", "properties": {}},
                        ),
                    },
                }
            )

        kwargs: dict[str, Any] = {
            "model": self._model,
            "messages": _format_messages_for_litellm(messages),
            "max_tokens": max_tokens,
            "stream": True,
            "stream_options": {"include_usage": True},
            "drop_params": True,
            "timeout": self._timeout,
        }
        if formatted_tools:
            kwargs["tools"] = formatted_tools
        if self._api_key:
            kwargs["api_key"] = self._api_key
        if self._base_url:
            kwargs["api_base"] = self._base_url

        acompletion = self._get_acompletion()
        stream = await acompletion(**kwargs)

        # Accumulate streamed tool_call fragments by index before emitting complete calls
        tool_buffers: dict[int, dict[str, str]] = {}
        usage_chunk: Any = None

        async for chunk in stream:
            usage = _extract_attr(chunk, "usage")
            if usage is not None:
                usage_chunk = chunk

            choices = _extract_attr(chunk, "choices") or []
            if not choices:
                continue
            delta = _extract_attr(choices[0], "delta")
            if delta is None:
                continue

            content = _extract_attr(delta, "content")
            if isinstance(content, str) and content:
                yield LLMChunk(text=content)

            delta_tool_calls = _extract_attr(delta, "tool_calls") or []
            for tc_delta in delta_tool_calls:
                idx = int(_extract_attr(tc_delta, "index", 0) or 0)
                buf = tool_buffers.setdefault(
                    idx,
                    {"id": "", "name": "", "arguments": ""},
                )
                tc_id = _extract_attr(tc_delta, "id")
                if isinstance(tc_id, str) and tc_id:
                    buf["id"] = tc_id
                fn = _extract_attr(tc_delta, "function")
                if fn is not None:
                    fn_name = _extract_attr(fn, "name")
                    if isinstance(fn_name, str) and fn_name:
                        buf["name"] += fn_name
                    fn_args = _extract_attr(fn, "arguments")
                    if isinstance(fn_args, str) and fn_args:
                        buf["arguments"] += fn_args

        if usage_chunk is not None:
            cost = self._estimate_cost(usage_chunk)
            if cost > 0:
                yield LLMChunk(usage_cost_usd=cost)

        for idx in sorted(tool_buffers.keys()):
            buf = tool_buffers[idx]
            raw_name = buf["name"].strip()
            if not raw_name:
                continue
            canonical_name = encoded_to_original.get(raw_name, raw_name)
            parsed_args: dict[str, Any]
            raw_args = buf["arguments"].strip()
            if raw_args:
                try:
                    loaded = json.loads(raw_args)
                    parsed_args = loaded if isinstance(loaded, dict) else {"value": loaded}
                except json.JSONDecodeError:
                    parsed_args = {}
            else:
                parsed_args = {}

            yield LLMChunk(
                tool_call=LLMToolCall(
                    name=canonical_name,
                    arguments=parsed_args,
                    call_id=buf["id"] or f"call_{uuid4().hex[:12]}",
                )
            )

    def _estimate_cost(self, usage_chunk: Any) -> float:
        try:
            os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
            import litellm

            cost_fn: Any = litellm.completion_cost
            val = cost_fn(completion_response=usage_chunk, model=self._model)
            return float(val) if val is not None else 0.0
        except Exception:
            return 0.0


def create_llm_client(settings: KodaSettings) -> LLMClient:
    """Instantiate the configured provider-agnostic LLM client.

    Only uses DeterministicMockLLMClient when KODA_LLM_PROVIDER is explicitly "mock".
    """
    provider = settings.llm_provider.strip().lower()
    if provider == "mock":
        return DeterministicMockLLMClient()

    api_key = settings.llm_api_key.get_secret_value().strip()
    if not api_key and provider not in _LOCAL_NO_KEY_PROVIDERS and not settings.llm_base_url:
        raise ValueError(
            f"KODA_LLM_API_KEY must be set when KODA_LLM_PROVIDER={settings.llm_provider!r}."
        )

    return LiteLLMClient(
        provider=provider,
        model=settings.llm_model,
        api_key=api_key,
        base_url=settings.llm_base_url,
    )
