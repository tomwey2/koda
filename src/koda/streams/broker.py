"""Redis Streams broker protocol, Redis implementation, and offline InMemory broker."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Protocol

from pydantic import BaseModel
from redis.asyncio import Redis
from redis.exceptions import ResponseError


class StreamEntry(BaseModel):
    """Single entry read from a Redis Stream."""

    id: str
    fields: dict[str, str]


class ClaimedEntry(BaseModel):
    """Pending entry reclaimed via XAUTOCLAIM with delivery count."""

    id: str
    fields: dict[str, str]
    times_delivered: int


class StreamBroker(Protocol):
    """Protocol abstracting Redis Streams for production and offline tests."""

    async def ping(self) -> bool: ...

    async def xadd(
        self,
        stream: str,
        fields: dict[str, str],
        *,
        maxlen: int | None = None,
    ) -> str: ...

    async def xlen(self, stream: str) -> int: ...

    async def xread(
        self,
        stream: str,
        last_id: str,
        *,
        block_ms: int = 15_000,
        count: int = 50,
    ) -> list[StreamEntry]: ...

    async def ensure_group(self, stream: str, group: str, start_id: str = "0-0") -> None: ...

    async def xreadgroup(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        block_ms: int = 1_000,
        count: int = 10,
    ) -> list[StreamEntry]: ...

    async def xack(self, stream: str, group: str, entry_id: str) -> int: ...

    async def xautoclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int,
        count: int = 10,
    ) -> list[ClaimedEntry]: ...

    async def expire(self, key: str, seconds: int) -> None: ...

    async def set_control(self, key: str, value: str, *, ttl_seconds: int = 3600) -> None: ...

    async def get_control(self, key: str) -> str | None: ...

    async def close(self) -> None: ...


class RedisStreamBroker:
    """Production StreamBroker backed by Redis / Valkey via redis.asyncio."""

    def __init__(self, redis_url: str) -> None:
        # redis>=8 defaults socket_timeout=5s, which breaks blocking XREAD/XREADGROUP
        # calls whose BLOCK duration (e.g. 15s SSE keepalive) exceeds 5s.
        self._client: Redis = Redis.from_url(
            redis_url,
            decode_responses=True,
            socket_timeout=None,
            socket_connect_timeout=5.0,
            health_check_interval=30,
        )

    async def ping(self) -> bool:
        try:
            result = await asyncio.wait_for(self._client.ping(), timeout=2.0)
            return bool(result)
        except Exception:
            return False

    async def xadd(
        self,
        stream: str,
        fields: dict[str, str],
        *,
        maxlen: int | None = None,
    ) -> str:
        raw_fields: dict[Any, Any] = dict(fields)
        if maxlen is not None:
            entry_id = await self._client.xadd(
                stream,
                raw_fields,
                maxlen=maxlen,
                approximate=True,
            )
        else:
            entry_id = await self._client.xadd(stream, raw_fields)
        return str(entry_id)

    async def xlen(self, stream: str) -> int:
        return int(await self._client.xlen(stream))

    async def xread(
        self,
        stream: str,
        last_id: str,
        *,
        block_ms: int = 15_000,
        count: int = 50,
    ) -> list[StreamEntry]:
        response: Any = await self._client.xread(
            streams={stream: last_id},
            block=block_ms,
            count=count,
        )
        entries: list[StreamEntry] = []
        for _stream_name, items in response or []:
            for entry_id, raw_fields in items:
                entries.append(
                    StreamEntry(
                        id=str(entry_id),
                        fields={str(k): str(v) for k, v in raw_fields.items()},
                    )
                )
        return entries

    async def ensure_group(self, stream: str, group: str, start_id: str = "0-0") -> None:
        try:
            await self._client.xgroup_create(stream, group, id=start_id, mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def xreadgroup(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        block_ms: int = 1_000,
        count: int = 10,
    ) -> list[StreamEntry]:
        response: Any = await self._client.xreadgroup(
            groupname=group,
            consumername=consumer,
            streams={stream: ">"},
            block=block_ms,
            count=count,
        )
        entries: list[StreamEntry] = []
        for _stream_name, items in response or []:
            for entry_id, raw_fields in items:
                entries.append(
                    StreamEntry(
                        id=str(entry_id),
                        fields={str(k): str(v) for k, v in raw_fields.items()},
                    )
                )
        return entries

    async def xack(self, stream: str, group: str, entry_id: str) -> int:
        return int(await self._client.xack(stream, group, entry_id))

    async def xautoclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int,
        count: int = 10,
    ) -> list[ClaimedEntry]:
        result = await self._client.xautoclaim(
            name=stream,
            groupname=group,
            consumername=consumer,
            min_idle_time=min_idle_ms,
            start_id="0-0",
            count=count,
        )
        if not result or len(result) < 2:
            return []
        claimed_raw = result[1]
        claimed: list[ClaimedEntry] = []
        for entry_id, raw_fields in claimed_raw:
            eid = str(entry_id)
            pending_info = await self._client.xpending_range(
                name=stream,
                groupname=group,
                min=eid,
                max=eid,
                count=1,
            )
            deliveries = 1
            if pending_info:
                deliveries = int(pending_info[0].get("times_delivered", 1))
            claimed.append(
                ClaimedEntry(
                    id=eid,
                    fields={str(k): str(v) for k, v in raw_fields.items()},
                    times_delivered=deliveries,
                )
            )
        return claimed

    async def expire(self, key: str, seconds: int) -> None:
        await self._client.expire(key, seconds)

    async def set_control(self, key: str, value: str, *, ttl_seconds: int = 3600) -> None:
        await self._client.set(key, value, ex=ttl_seconds)

    async def get_control(self, key: str) -> str | None:
        val = await self._client.get(key)
        return str(val) if val is not None else None

    async def close(self) -> None:
        await self._client.aclose()


def _parse_id(stream_id: str) -> tuple[int, int]:
    ms_str, seq_str = stream_id.split("-", 1)
    return int(ms_str), int(seq_str)


@dataclass
class _PendingRecord:
    entry: StreamEntry
    consumer: str
    delivered_at_ms: int
    times_delivered: int


@dataclass
class _GroupState:
    last_delivered_id: tuple[int, int]
    pending: dict[str, _PendingRecord]


class InMemoryStreamBroker:
    """Faithful offline Redis Streams broker for unit & integration tests."""

    def __init__(self) -> None:
        self._streams: dict[str, deque[StreamEntry]] = {}
        self._expirations: dict[str, float] = {}
        self._controls: dict[str, tuple[str, float]] = {}
        self._groups: dict[tuple[str, str], _GroupState] = {}
        self._last_ms = 0
        self._last_seq = 0
        self._cond = asyncio.Condition()

    def _now_ms(self) -> int:
        return int(time.time() * 1000)

    def _prune_expired(self, key: str) -> None:
        exp = self._expirations.get(key)
        if exp is not None and time.monotonic() >= exp:
            self._streams.pop(key, None)
            self._expirations.pop(key, None)

    def _next_id(self) -> str:
        now_ms = self._now_ms()
        if now_ms > self._last_ms:
            self._last_ms = now_ms
            self._last_seq = 0
        else:
            self._last_seq += 1
        return f"{self._last_ms}-{self._last_seq}"

    async def ping(self) -> bool:
        return True

    async def xadd(
        self,
        stream: str,
        fields: dict[str, str],
        *,
        maxlen: int | None = None,
    ) -> str:
        async with self._cond:
            self._prune_expired(stream)
            entry_id = self._next_id()
            q = self._streams.setdefault(stream, deque())
            q.append(StreamEntry(id=entry_id, fields=dict(fields)))
            if maxlen is not None:
                while len(q) > maxlen:
                    q.popleft()
            self._cond.notify_all()
            return entry_id

    async def xlen(self, stream: str) -> int:
        self._prune_expired(stream)
        return len(self._streams.get(stream, ()))

    def _entries_after(self, stream: str, last_id: str, count: int) -> list[StreamEntry]:
        self._prune_expired(stream)
        entries = self._streams.get(stream)
        if not entries:
            return []
        cursor = _parse_id(last_id)
        result: list[StreamEntry] = []
        for entry in entries:
            if _parse_id(entry.id) > cursor:
                result.append(entry)
                if len(result) >= count:
                    break
        return result

    async def xread(
        self,
        stream: str,
        last_id: str,
        *,
        block_ms: int = 15_000,
        count: int = 50,
    ) -> list[StreamEntry]:
        async with self._cond:
            self._prune_expired(stream)
            effective_id = last_id
            if effective_id == "$":
                entries = self._streams.get(stream)
                effective_id = entries[-1].id if entries else "0-0"

            ready = self._entries_after(stream, effective_id, count)
            if ready or block_ms <= 0:
                return ready

            deadline = time.monotonic() + (block_ms / 1000.0)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return []
                try:
                    await asyncio.wait_for(self._cond.wait(), timeout=remaining)
                except TimeoutError:
                    return []
                ready = self._entries_after(stream, effective_id, count)
                if ready:
                    return ready

    async def ensure_group(self, stream: str, group: str, start_id: str = "0-0") -> None:
        async with self._cond:
            key = (stream, group)
            if key in self._groups:
                return
            self._streams.setdefault(stream, deque())
            if start_id == "$":
                entries = self._streams[stream]
                last_tup = _parse_id(entries[-1].id) if entries else (0, 0)
            else:
                last_tup = _parse_id("0-0" if start_id == "0" else start_id)
            self._groups[key] = _GroupState(last_delivered_id=last_tup, pending={})

    def _pull_group_entries(
        self,
        stream: str,
        group: str,
        consumer: str,
        count: int,
    ) -> list[StreamEntry]:
        state = self._groups[(stream, group)]
        entries = self._streams.get(stream, deque())
        out: list[StreamEntry] = []
        now_ms = self._now_ms()
        for entry in entries:
            eid_tup = _parse_id(entry.id)
            if eid_tup > state.last_delivered_id:
                state.last_delivered_id = eid_tup
                state.pending[entry.id] = _PendingRecord(
                    entry=entry,
                    consumer=consumer,
                    delivered_at_ms=now_ms,
                    times_delivered=1,
                )
                out.append(entry)
                if len(out) >= count:
                    break
        return out

    async def xreadgroup(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        block_ms: int = 1_000,
        count: int = 10,
    ) -> list[StreamEntry]:
        async with self._cond:
            if (stream, group) not in self._groups:
                raise RuntimeError(f"Consumer group {group!r} not initialized for {stream!r}")
            ready = self._pull_group_entries(stream, group, consumer, count)
            if ready or block_ms <= 0:
                return ready

            deadline = time.monotonic() + (block_ms / 1000.0)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return []
                try:
                    await asyncio.wait_for(self._cond.wait(), timeout=remaining)
                except TimeoutError:
                    return []
                ready = self._pull_group_entries(stream, group, consumer, count)
                if ready:
                    return ready

    async def xack(self, stream: str, group: str, entry_id: str) -> int:
        async with self._cond:
            state = self._groups.get((stream, group))
            if state is None:
                return 0
            return 1 if state.pending.pop(entry_id, None) is not None else 0

    async def xautoclaim(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int,
        count: int = 10,
    ) -> list[ClaimedEntry]:
        async with self._cond:
            state = self._groups.get((stream, group))
            if state is None:
                return []
            now_ms = self._now_ms()
            claimed: list[ClaimedEntry] = []
            for rec in list(state.pending.values()):
                if now_ms - rec.delivered_at_ms >= min_idle_ms:
                    rec.consumer = consumer
                    rec.delivered_at_ms = now_ms
                    rec.times_delivered += 1
                    claimed.append(
                        ClaimedEntry(
                            id=rec.entry.id,
                            fields=dict(rec.entry.fields),
                            times_delivered=rec.times_delivered,
                        )
                    )
                    if len(claimed) >= count:
                        break
            return claimed

    async def expire(self, key: str, seconds: int) -> None:
        async with self._cond:
            self._expirations[key] = time.monotonic() + seconds

    async def set_control(self, key: str, value: str, *, ttl_seconds: int = 3600) -> None:
        self._controls[key] = (value, time.monotonic() + ttl_seconds)

    async def get_control(self, key: str) -> str | None:
        item = self._controls.get(key)
        if item is None:
            return None
        val, expires_at = item
        if time.monotonic() >= expires_at:
            self._controls.pop(key, None)
            return None
        return val

    async def close(self) -> None:
        return None
