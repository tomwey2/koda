"""Deterministic observer ingesting CleanKoda task SSE & FlowKoda snapshots (koda-observer)."""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any

from koda.connectors.cleankoda import CleanKodaConnector
from koda.connectors.flowkoda import FlowKodaConnector
from koda.domain.models import EventType, StreamEventEnvelope
from koda.storage.repository import KodaRepository
from koda.streams.broker import StreamBroker
from koda.streams.keys import COCKPIT_EVENTS_MAXLEN, COCKPIT_EVENTS_STREAM

_ACTIVE_CLEANKODA_STATUSES: frozenset[str] = frozenset({"queued", "pending", "running", "active"})


class KodaObserver:
    """Zero-LLM deterministic watchdog publishing live status to `koda:events:cockpit`."""

    def __init__(
        self,
        *,
        repo: KodaRepository,
        broker: StreamBroker,
        cleankoda: CleanKodaConnector,
        flowkoda: FlowKodaConnector,
        poll_interval_seconds: float = 10.0,
    ) -> None:
        self._repo = repo
        self._broker = broker
        self._cleankoda = cleankoda
        self._flowkoda = flowkoda
        self._poll_interval = poll_interval_seconds
        self._active_task_streams: dict[str, asyncio.Task[None]] = {}

    @staticmethod
    def task_cursor_source(task_id: str) -> str:
        """Return durable cursor key for a specific CleanKoda task SSE stream."""
        return f"cleankoda:task:{task_id}"

    async def _publish_cockpit_event(self, event: EventType, data: dict[str, Any]) -> str:
        env = StreamEventEnvelope(event=event, data=data)
        return await self._broker.xadd(
            COCKPIT_EVENTS_STREAM,
            {"event": env.event.value, "payload": env.model_dump_json()},
            maxlen=COCKPIT_EVENTS_MAXLEN,
        )

    async def sync_snapshots_once(self) -> None:
        """Refresh and persist sanitized health/state snapshots for both agents."""
        ck_snap = await self._cleankoda.snapshot()
        await self._repo.upsert_agent_snapshot(ck_snap)
        await self._publish_cockpit_event(
            EventType.AGENT_STATUS_CHANGED,
            ck_snap.model_dump(mode="json"),
        )

        fk_snap = await self._flowkoda.snapshot()
        await self._repo.upsert_agent_snapshot(fk_snap)
        await self._publish_cockpit_event(
            EventType.FLOWKODA_SNAPSHOT,
            fk_snap.model_dump(mode="json"),
        )

        # Attach per-task resumable SSE followers to any active CleanKoda tasks
        if ck_snap.health.reachable:
            tasks = ck_snap.summary.get("tasks", [])
            if isinstance(tasks, list):
                for item in tasks:
                    if not isinstance(item, dict):
                        continue
                    task_id = item.get("task_id")
                    status = str(item.get("status", "")).lower()
                    if (
                        isinstance(task_id, str)
                        and status in _ACTIVE_CLEANKODA_STATUSES
                        and task_id not in self._active_task_streams
                    ):
                        self._active_task_streams[task_id] = asyncio.create_task(
                            self._follow_cleankoda_task(task_id)
                        )

    async def consume_cleankoda_task_sse_once(self, task_id: str) -> int:
        """Consume a CleanKoda task's resumable SSE stream using persisted `Last-Event-ID`.

        Persists every processed SSE `id` durably so reconnects never lose or
        duplicate events. Returns count of new events processed before EOF.
        """
        cursor_source = self.task_cursor_source(task_id)
        cursor = await self._repo.get_stream_cursor(cursor_source)
        seen_count = 0
        async for sse_id, event_name, payload in self._cleankoda.stream_task_events(
            task_id,
            last_event_id=cursor,
        ):
            if sse_id is not None and sse_id == cursor:
                continue
            await self._publish_cockpit_event(
                EventType.CLEANKODA_EVENT,
                {
                    "task_id": task_id,
                    "sse_id": sse_id,
                    "event": event_name,
                    "data": payload,
                },
            )
            if sse_id is not None:
                await self._repo.set_stream_cursor(cursor_source, sse_id)
                cursor = sse_id
            seen_count += 1
        return seen_count

    async def _follow_cleankoda_task(self, task_id: str) -> None:
        try:
            await self.consume_cleankoda_task_sse_once(task_id)
        except Exception:
            pass
        finally:
            self._active_task_streams.pop(task_id, None)

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Run periodic agent snapshot sync and per-task CleanKoda SSE followers."""
        stop = stop_event or asyncio.Event()
        try:
            while not stop.is_set():
                await self.sync_snapshots_once()
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self._poll_interval)
                except TimeoutError:
                    continue
        finally:
            for task in list(self._active_task_streams.values()):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            self._active_task_streams.clear()
