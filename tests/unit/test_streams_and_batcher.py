"""Unit tests for Redis Streams keys, TokenBatcher, and InMemoryStreamBroker."""

from __future__ import annotations

from pathlib import Path

import pytest

from koda.domain.models import AuditEntry
from koda.storage.repository import KodaRepository
from koda.streams.batcher import TokenBatcher
from koda.streams.broker import InMemoryStreamBroker, RedisStreamBroker
from koda.streams.keys import validate_stream_id


def test_validate_stream_id() -> None:
    assert validate_stream_id("1733840123510-0") == "1733840123510-0"
    assert validate_stream_id("0-0") == "0-0"
    assert validate_stream_id("$", allow_special=True) == "$"
    assert validate_stream_id("0", allow_special=True) == "0-0"

    for bad in ["", "invalid", "123", "123-abc", "1-2-3", "$"]:
        with pytest.raises(ValueError):
            validate_stream_id(bad)


async def test_token_batcher_micro_batches_and_flushes() -> None:
    emitted: list[tuple[str, int]] = []

    async def _emit(delta: str, index: int) -> None:
        emitted.append((delta, index))

    batcher = TokenBatcher(_emit, max_chunks=3, flush_interval_s=10.0)
    await batcher.add("a")
    await batcher.add("b")
    assert emitted == []
    await batcher.add("c")
    assert emitted == [("abc", 0)]
    await batcher.add("d")
    await batcher.flush()
    assert emitted == [("abc", 0), ("d", 1)]


async def test_inmemory_broker_group_and_autoclaim() -> None:
    broker = InMemoryStreamBroker()
    await broker.ensure_group("s:cmd", "workers")
    id1 = await broker.xadd("s:cmd", {"k": "v1"})
    id2 = await broker.xadd("s:cmd", {"k": "v2"})
    assert id1 != id2
    assert await broker.xlen("s:cmd") == 2

    pulled = await broker.xreadgroup("s:cmd", "workers", "w1", block_ms=50, count=2)
    assert [e.id for e in pulled] == [id1, id2]

    await broker.xack("s:cmd", "workers", id1)
    claimed = await broker.xautoclaim("s:cmd", "workers", "w2", min_idle_ms=0, count=5)
    assert len(claimed) == 1
    assert claimed[0].id == id2
    assert claimed[0].times_delivered == 2


def test_redis_broker_disables_socket_read_timeout_for_blocking_xread() -> None:
    broker = RedisStreamBroker("redis://127.0.0.1:6379/0")
    kwargs = broker._client.connection_pool.connection_kwargs
    assert kwargs["socket_timeout"] is None
    assert kwargs["socket_connect_timeout"] == 5.0


async def test_sqlite_repository_handles_concurrent_multi_connection_access(
    tmp_path: Path,
) -> None:
    db_file = str(tmp_path / "concurrent.db")
    repo_api = KodaRepository(db_file)
    repo_observer = KodaRepository(db_file)
    await repo_api.initialize()
    await repo_observer.initialize()
    try:
        for i in range(15):
            await repo_observer.append_audit(
                AuditEntry(actor="observer", channel="observer", action=f"tick.{i}")
            )
            assert await repo_api.expire_stale_proposals() == 0
        entries = await repo_api.list_audit_entries(limit=50)
        assert len(entries) == 15
    finally:
        await repo_observer.close()
        await repo_api.close()
