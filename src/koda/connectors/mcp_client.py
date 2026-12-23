"""Lightweight Streamable HTTP MCP JSON-RPC client built on httpx."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

import httpx


class McpHttpError(RuntimeError):
    """Raised when an MCP Streamable HTTP call fails at transport, JSON-RPC, or tool level."""


@dataclass(frozen=True)
class McpToolDefinition:
    """Discovered MCP tool schema and safety annotations."""

    name: str
    description: str
    input_schema: dict[str, Any] = field(default_factory=dict)
    read_only_hint: bool = False
    destructive_hint: bool = False
    idempotent_hint: bool = False


class McpHttpClient:
    """Stateless Streamable HTTP MCP client (`tools/list` & `tools/call`) using httpx."""

    def __init__(
        self,
        base_url: str,
        endpoint_path: str,
        *,
        api_token: str = "",
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._endpoint_path = (
            endpoint_path if endpoint_path.startswith("/") else f"/{endpoint_path}"
        )
        self._api_token = api_token
        self._external_client = client
        self._timeout = timeout_seconds
        self._req_counter = 0

    def _next_id(self) -> int:
        self._req_counter += 1
        return self._req_counter

    def _headers(self, *, idempotency_key: str | None = None) -> dict[str, str]:
        headers = {
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        }
        if self._api_token:
            headers["Authorization"] = f"Bearer {self._api_token}"
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        return headers

    def _client(self) -> httpx.AsyncClient:
        if self._external_client is not None:
            return self._external_client
        return httpx.AsyncClient(base_url=self._base_url, timeout=self._timeout)

    @staticmethod
    def _decode_rpc_response(resp: httpx.Response) -> dict[str, Any]:
        content_type = resp.headers.get("content-type", "").lower()
        if "text/event-stream" in content_type:
            last_payload: dict[str, Any] | None = None
            for raw_line in resp.text.splitlines():
                line = raw_line.strip()
                if not line.startswith("data:"):
                    continue
                data_part = line[5:].strip()
                if not data_part:
                    continue
                parsed = json.loads(data_part)
                if isinstance(parsed, dict) and ("result" in parsed or "error" in parsed):
                    last_payload = parsed
            if last_payload is None:
                raise McpHttpError("MCP SSE response did not contain a JSON-RPC payload.")
            return last_payload

        try:
            body = resp.json()
        except ValueError as exc:
            raise McpHttpError(f"Invalid JSON from MCP endpoint: {exc}") from exc
        if not isinstance(body, dict):
            raise McpHttpError("Expected JSON-RPC object from MCP endpoint.")
        return body

    async def _rpc(
        self,
        method: str,
        params: dict[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        own_client = self._external_client is None
        client = self._client()
        payload = {
            "jsonrpc": "2.0",
            "id": self._next_id(),
            "method": method,
            "params": params,
        }
        try:
            resp = await client.post(
                self._endpoint_path,
                headers=self._headers(idempotency_key=idempotency_key),
                json=payload,
            )
            resp.raise_for_status()
            rpc_body = self._decode_rpc_response(resp)
        except McpHttpError:
            raise
        except httpx.HTTPStatusError as exc:
            detail = exc.response.text
            raise McpHttpError(f"HTTP {exc.response.status_code}: {detail}") from exc
        except Exception as exc:
            raise McpHttpError(str(exc)) from exc
        finally:
            if own_client:
                await client.aclose()

        if "error" in rpc_body and rpc_body["error"] is not None:
            err = rpc_body["error"]
            if isinstance(err, dict):
                raise McpHttpError(f"JSON-RPC error {err.get('code')}: {err.get('message')}")
            raise McpHttpError(f"JSON-RPC error: {err}")

        result = rpc_body.get("result")
        if not isinstance(result, dict):
            raise McpHttpError("MCP JSON-RPC response missing object 'result'.")
        return result

    async def list_tools(self) -> list[McpToolDefinition]:
        """Discover all tools exposed by this scoped MCP endpoint."""
        result = await self._rpc("tools/list", {})
        raw_tools = result.get("tools", [])
        if not isinstance(raw_tools, list):
            raise McpHttpError("MCP tools/list response 'tools' is not a list.")

        discovered: list[McpToolDefinition] = []
        for entry in raw_tools:
            if not isinstance(entry, dict) or not entry.get("name"):
                continue
            annotations = entry.get("annotations")
            ann = annotations if isinstance(annotations, dict) else {}
            schema = entry.get("inputSchema")
            input_schema = schema if isinstance(schema, dict) else {"type": "object"}
            discovered.append(
                McpToolDefinition(
                    name=str(entry["name"]),
                    description=str(entry.get("description") or ""),
                    input_schema=input_schema,
                    read_only_hint=bool(ann.get("readOnlyHint", False)),
                    destructive_hint=bool(ann.get("destructiveHint", False)),
                    idempotent_hint=bool(ann.get("idempotentHint", False)),
                )
            )
        return discovered

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        *,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Invoke an MCP tool and parse its structured or JSON text response."""
        result = await self._rpc(
            "tools/call",
            {"name": name, "arguments": arguments},
            idempotency_key=idempotency_key,
        )
        if result.get("isError") is True:
            error_text = self._extract_text(result) or "MCP tool returned isError=true"
            raise McpHttpError(error_text)

        structured = result.get("structuredContent")
        if isinstance(structured, dict):
            return structured

        text = self._extract_text(result)
        if text is None:
            return result
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return parsed
            return {"items": parsed}
        except ValueError:
            return {"text": text}

    @staticmethod
    def _extract_text(result: dict[str, Any]) -> str | None:
        content = result.get("content")
        if not isinstance(content, list):
            return None
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text" and "text" in item:
                return str(item["text"])
        return None
