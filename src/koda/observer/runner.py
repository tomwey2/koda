"""Deterministic observer ingesting CleanKoda SSE and FlowKoda snapshots (koda-observer)."""

from __future__ import annotations

import asyncio
import random
from typing import Any

from koda.connectors.cleankoda import CleanKodaConnector
from koda.connectors.flowkoda import FlowKodaConnector
from koda.domain.models import EventType, StreamEventEnvelope
from koda.storage.repository import KodaRepository
from koda.streams.broker import StreamBroker
from koda.streams.keys import COCKPIT_EVENTS_MAXLEN, COCKPIT_EVENTS_STREAM


class KodaObserver:
    """Zero-LLM deterministic watchdog publishing live status to `koda:events:cockpit`."""

    CLEANKODA_CURSOR_SOURCE = "cleankoda"

    def __init__(
        self,
        *,
        repo: KodaRepository,
        broker: StreamBroker,
        cleankoda: CleanKodaConnector,
        flowkoda: FlowKodaConnector,
        poll_interval_seconds: float = 60.0,
    ) -> None:
        self._repo = repo
        self._broker = broker
        self._cleankoda = cleankoda
        self._flowkoda = flowkoda
        self._poll_interval = poll_interval_seconds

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

    async def consume_cleankoda_sse_once(self) -> int:
        """Consume CleanKoda's resumable SSE stream using persisted `Last-Event-ID`.

        Persists every processed SSE `id` durably so reconnects never lose or
        duplicate events. Returns number of events processed before EOF.
        """
        cursor = await self._repo.get_stream_cursor(self.CLEANKODA_CURSOR_SOURCE)
        seen_count = 0
        async for sse_id, event_name, payload in self._cleankoda.stream_events(
            last_event_id=cursor
        ):
            if sse_id is not None and sse_id == cursor:
                continue
            await self._publish_cockpit_event(
                EventType.CLEANKODA_EVENT,
                {"sse_id": sse_id, "event": event_name, "data": payload},
            )
            if sse_id is not None:
                await self._repo.set_stream_cursor(self.CLEANKODA_CURSOR_SOURCE, sse_id)
                cursor = sse_id
            seen_count += 1
        return seen_count

    async def run_cleankoda_sse_loop(self, stop_event: asyncio.Event) -> None:
        """Reconnectable CleanKoda SSE loop with exponential backoff + jitter."""
        backoff = 1.0
        while not stop_event.is_set():
            try:
                await self.consume_cleankoda_sse_once()
                backoff = 1.0
            except Exception:
                pass
            delay = min(backoff, 30.0) + random.uniform(0.0, 0.5)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=delay)
            except TimeoutError:
                backoff = min(backoff * 2.0, 30.0)

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Run CleanKoda resumable SSE ingestion and periodic snapshot checks in parallel."""
        stop = stop_event or asyncio.Event()

        async def _poll_loop() -> None:
            while not stop.is_set():
                await self.sync_snapshots_once()
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self._poll_interval)
                except TimeoutError:
                    continue

        await asyncio.gather(
            self.run_cleankoda_sse_loop(stop),
            _poll_loop(),
        )
