"""Token micro-batcher for LLM delta streaming over Redis Streams."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable


class TokenBatcher:
    """Micro-batches LLM text deltas to avoid single-token Redis XADD floods.

    Flushes automatically when `max_chunks` or `flush_interval_s` is reached,
    and explicitly via `flush()` before step transitions or terminal events.
    """

    def __init__(
        self,
        emit: Callable[[str, int], Awaitable[None]],
        *,
        max_chunks: int = 8,
        flush_interval_s: float = 0.06,
    ) -> None:
        self._emit = emit
        self._max_chunks = max(1, max_chunks)
        self._flush_interval_s = max(0.0, flush_interval_s)
        self._buffer: list[str] = []
        self._last_flush = time.monotonic()
        self._batch_index = 0

    async def add(self, token: str) -> None:
        """Append a token delta and flush if batching thresholds are met."""
        if not token:
            return
        self._buffer.append(token)
        elapsed = time.monotonic() - self._last_flush
        if len(self._buffer) >= self._max_chunks or elapsed >= self._flush_interval_s:
            await self.flush()

    async def flush(self) -> None:
        """Emit any buffered tokens immediately."""
        if not self._buffer:
            return
        combined = "".join(self._buffer)
        self._buffer.clear()
        self._last_flush = time.monotonic()
        idx = self._batch_index
        self._batch_index += 1
        await self._emit(combined, idx)
