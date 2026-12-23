"""Offline integration tests covering stateless API, Redis Streams + SSE, Worker & Observer."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from koda.api.app import create_app
from koda.config import KodaSettings
from koda.connectors.cleankoda import CleanKodaConnector
from koda.connectors.flowkoda import FlowKodaConnector
from koda.domain.models import (
    CommandEnvelope,
    CommandType,
    EventType,
    ProposalRecord,
    ProposalStatus,
    RunRecord,
    RunStatus,
    StreamEventEnvelope,
)
from koda.llm.client import DeterministicMockLLMClient
from koda.observer.runner import KodaObserver
from koda.storage.repository import KodaRepository
from koda.streams.broker import InMemoryStreamBroker
from koda.streams.keys import (
    COCKPIT_EVENTS_STREAM,
    COMMANDS_STREAM,
    DLQ_STREAM,
    WORKER_GROUP,
    run_events_stream,
)
from koda.worker.runner import KodaWorker


def _parse_sse_frames(raw_text: str) -> list[dict[str, str]]:
    frames: list[dict[str, str]] = []
    for block in raw_text.split("\n\n"):
        if not block.strip() or block.startswith(":"):
            continue
        frame: dict[str, str] = {}
        for line in block.splitlines():
            if line.startswith("id:"):
                frame["id"] = line.removeprefix("id:").strip()
            elif line.startswith("event:"):
                frame["event"] = line.removeprefix("event:").strip()
            elif line.startswith("data:"):
                frame["data"] = line.removeprefix("data:").strip()
        if frame:
            frames.append(frame)
    return frames


@pytest.fixture
def owner_headers() -> dict[str, str]:
    return {"Authorization": "Bearer test-owner-token"}


async def test_unauthenticated_api_and_sse_rejected(owner_headers: dict[str, str]) -> None:
    settings = KodaSettings(
        db_path=":memory:",
        api_token="test-owner-token",  # type: ignore[arg-type]
    )
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    app = create_app(settings=settings, repo=repo, broker=broker)

    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://koda.test") as client:
            # Health is public
            health = await client.get("/api/v1/health")
            assert health.status_code == 200
            assert health.json()["status"] == "ok"

            # Protected routes reject missing/bad auth
            for path in ["/api/v1/overview", "/api/v1/events", "/api/v1/proposals"]:
                res = await client.get(path)
                assert res.status_code == 401

            bad = await client.get("/api/v1/overview", headers={"Authorization": "Bearer wrong"})
            assert bad.status_code == 401

            ok = await client.get("/api/v1/overview", headers=owner_headers)
            assert ok.status_code == 200
    finally:
        await repo.close()


async def test_e2e_async_run_late_sse_subscribe_and_last_event_id_replay(
    owner_headers: dict[str, str],
) -> None:
    settings = KodaSettings(
        db_path=":memory:",
        api_token="test-owner-token",  # type: ignore[arg-type]
        sse_keepalive_seconds=0.2,
    )
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    app = create_app(settings=settings, repo=repo, broker=broker)

    worker = KodaWorker(
        settings=settings,
        repo=repo,
        broker=broker,
        llm_client=DeterministicMockLLMClient(),
        connectors=[],
    )
    await worker.initialize()

    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://koda.test") as client:
            sess_res = await client.post(
                "/api/v1/sessions",
                headers=owner_headers,
                json={"title": "Test Chat"},
            )
            assert sess_res.status_code == 201
            session_id = sess_res.json()["id"]

            msg_res = await client.post(
                f"/api/v1/sessions/{session_id}/messages",
                headers=owner_headers,
                json={"content": "Status update please"},
            )
            assert msg_res.status_code == 202
            run_id = msg_res.json()["run_id"]
            stream_url = msg_res.json()["stream_url"]

            # Worker completes BEFORE the client even opens SSE (eliminates Pub/Sub race!)
            processed = await worker.process_once(block_ms=50)
            assert processed == 1

            sse_res = await client.get(stream_url, headers=owner_headers)
            assert sse_res.status_code == 200
            assert sse_res.headers.get("x-accel-buffering") == "no"
            frames = _parse_sse_frames(sse_res.text)
            event_names = [f["event"] for f in frames]
            assert event_names[0] == EventType.RUN_STARTED.value
            assert EventType.LLM_DELTA.value in event_names
            assert event_names[-1] == EventType.RUN_COMPLETED.value

            # Gapless Last-Event-ID replay from middle frame
            mid_id = frames[1]["id"]
            replay_res = await client.get(
                stream_url,
                headers={**owner_headers, "Last-Event-ID": mid_id},
            )
            assert replay_res.status_code == 200
            replay_frames = _parse_sse_frames(replay_res.text)
            assert [f["id"] for f in replay_frames] == [f["id"] for f in frames[2:]]

            # Invalid Last-Event-ID rejected cleanly
            bad_cursor = await client.get(
                stream_url,
                headers={**owner_headers, "Last-Event-ID": "not-a-stream-id"},
            )
            assert bad_cursor.status_code == 400

            # System of Record fallback works independently of Redis stream
            run_res = await client.get(f"/api/v1/runs/{run_id}", headers=owner_headers)
            assert run_res.status_code == 200
            assert run_res.json()["status"] == RunStatus.COMPLETED.value
            assert "offline mock" in run_res.json()["output_text"]
    finally:
        await repo.close()


async def test_cockpit_global_sse_last_event_id_replay(owner_headers: dict[str, str]) -> None:
    settings = KodaSettings(
        db_path=":memory:",
        api_token="test-owner-token",  # type: ignore[arg-type]
    )
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    app = create_app(settings=settings, repo=repo, broker=broker)

    env1 = StreamEventEnvelope(event=EventType.OBSERVER_FINDING, data={"n": 1})
    env2 = StreamEventEnvelope(event=EventType.OBSERVER_FINDING, data={"n": 2})
    id1 = await broker.xadd(
        COCKPIT_EVENTS_STREAM,
        {"event": env1.event.value, "payload": env1.model_dump_json()},
    )
    id2 = await broker.xadd(
        COCKPIT_EVENTS_STREAM,
        {"event": env2.event.value, "payload": env2.model_dump_json()},
    )

    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://koda.test") as client:
            res = await client.get(
                "/api/v1/events?max_events=1",
                headers={**owner_headers, "Last-Event-ID": id1},
            )
            assert res.status_code == 200
            frames = _parse_sse_frames(res.text)
            assert len(frames) == 1
            assert frames[0]["id"] == id2
            assert json.loads(frames[0]["data"])["data"]["n"] == 2
    finally:
        await repo.close()


async def test_cooperative_cancellation_and_backpressure(owner_headers: dict[str, str]) -> None:
    settings = KodaSettings(
        db_path=":memory:",
        api_token="test-owner-token",  # type: ignore[arg-type]
        max_queue_depth=1,
    )
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    app = create_app(settings=settings, repo=repo, broker=broker)

    worker = KodaWorker(
        settings=settings,
        repo=repo,
        broker=broker,
        llm_client=DeterministicMockLLMClient(),
        connectors=[],
    )
    await worker.initialize()

    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://koda.test") as client:
            sid = (
                await client.post("/api/v1/sessions", headers=owner_headers, json={"title": "S"})
            ).json()["id"]

            r1 = await client.post(
                f"/api/v1/sessions/{sid}/messages",
                headers=owner_headers,
                json={"content": "first"},
            )
            assert r1.status_code == 202
            run_id = r1.json()["run_id"]

            # Queue depth == 1 == max_queue_depth -> backpressure 429
            r2 = await client.post(
                f"/api/v1/sessions/{sid}/messages",
                headers=owner_headers,
                json={"content": "second"},
            )
            assert r2.status_code == 429

            # Cancel before worker starts -> cooperative cancel emits run.cancelled
            cancel_res = await client.post(
                f"/api/v1/runs/{run_id}/cancel",
                headers=owner_headers,
            )
            assert cancel_res.status_code == 200

            await worker.process_once(block_ms=50)
            run_data = (await client.get(f"/api/v1/runs/{run_id}", headers=owner_headers)).json()
            assert run_data["status"] == RunStatus.CANCELLED.value

            sse = await client.get(f"/api/v1/runs/{run_id}/events", headers=owner_headers)
            frames = _parse_sse_frames(sse.text)
            assert frames[-1]["event"] == EventType.RUN_CANCELLED.value
    finally:
        await repo.close()


async def test_xautoclaim_moves_poison_job_to_dlq_and_emits_terminal_run_failed() -> None:
    settings = KodaSettings(db_path=":memory:", max_run_retries=1, claim_idle_ms=0)
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()

    worker = KodaWorker(
        settings=settings,
        repo=repo,
        broker=broker,
        llm_client=DeterministicMockLLMClient(),
        connectors=[],
        consumer_name="worker-recovery",
    )
    await worker.initialize()

    try:
        run = RunRecord(command_type=CommandType.CHAT_TURN, status=RunStatus.QUEUED)
        await repo.create_run(run)
        cmd = CommandEnvelope(run_id=run.id, command_type=CommandType.CHAT_TURN, payload={})
        await broker.xadd(COMMANDS_STREAM, {"run_id": run.id, "payload": cmd.model_dump_json()})

        # Simulate crashed worker pulling without XACK
        pulled = await broker.xreadgroup(COMMANDS_STREAM, WORKER_GROUP, "crashed-worker")
        assert len(pulled) == 1

        # Reclaimer claims (times_delivered becomes 2 > max_run_retries=1) -> DLQ + run.failed
        reclaimed = await worker.reclaim_stale_jobs(min_idle_ms=0)
        assert reclaimed == 1
        assert await broker.xlen(DLQ_STREAM) == 1

        updated_run = await repo.get_run(run.id)
        assert updated_run is not None
        assert updated_run.status is RunStatus.FAILED

        events = await broker.xread(run_events_stream(run.id), "0-0", block_ms=10)
        assert len(events) == 1
        assert events[0].fields["event"] == EventType.RUN_FAILED.value
    finally:
        await repo.close()


async def test_cleankoda_sse_reconnect_persists_last_event_id_without_duplicates() -> None:
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()

    received_headers: list[str | None] = []
    call_count = 0

    def ck_handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        if request.url.path == "/api/v1/tasks/t1/stream":
            call_count += 1
            last_id = request.headers.get("Last-Event-ID")
            received_headers.append(last_id)
            if call_count == 1:
                body = (
                    'id: 1\nevent: sandbox.claimed\ndata: {"task_id":"t1"}\n\n'
                    'id: 2\nevent: tool.started\ndata: {"task_id":"t1","tool":"fs.read"}\n\n'
                )
            else:
                # Even if upstream replays 2 or sends strictly newer 3, Koda deduplicates
                body = (
                    'id: 2\nevent: tool.started\ndata: {"task_id":"t1","tool":"fs.read"}\n\n'
                    'id: 3\nevent: task.completed\ndata: {"task_id":"t1"}\n\n'
                )
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                content=body.encode(),
            )
        if request.url.path == "/health":
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "backend": "DockerSandboxDriver",
                    "isolation_level": "hardened_docker",
                },
            )
        if request.url.path == "/api/v1/tasks":
            return httpx.Response(200, json=[{"task_id": "t1", "status": "completed"}])
        if request.url.path == "/api/v1/pool":
            return httpx.Response(200, json={"warm_ready": 2, "active_assigned": 0})
        if request.url.path == "/api/v1/audit":
            return httpx.Response(200, json=[{"decision": "ALLOW"}, {"decision": "DENY"}])
        return httpx.Response(404)

    transport = httpx.MockTransport(ck_handler)
    try:
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://cleankoda.test",
        ) as ck_client:
            cleankoda = CleanKodaConnector("http://cleankoda.test", client=ck_client)
            flowkoda = FlowKodaConnector("http://flowkoda.test")
            observer = KodaObserver(
                repo=repo,
                broker=broker,
                cleankoda=cleankoda,
                flowkoda=flowkoda,
            )

            snap = await cleankoda.snapshot()
            assert snap.health.status == "ok"
            assert "hardened_docker" in (snap.health.detail or "")
            assert snap.summary["pool"]["warm_ready"] == 2
            assert snap.summary["policy_denials"] == 1

            cursor_key = KodaObserver.task_cursor_source("t1")
            count1 = await observer.consume_cleankoda_task_sse_once("t1")
            assert count1 == 2
            assert await repo.get_stream_cursor(cursor_key) == "2"

            count2 = await observer.consume_cleankoda_task_sse_once("t1")
            assert count2 == 1
            assert received_headers == [None, "2"]
            assert await repo.get_stream_cursor(cursor_key) == "3"

            cockpit = await broker.xread(COCKPIT_EVENTS_STREAM, "0-0", block_ms=10)
            sse_ids = [json.loads(entry.fields["payload"])["data"]["sse_id"] for entry in cockpit]
            assert sse_ids == ["1", "2", "3"]
    finally:
        await repo.close()


async def test_proposal_approval_api_enqueues_and_executes_once(
    owner_headers: dict[str, str],
) -> None:
    settings = KodaSettings(
        db_path=":memory:",
        owner_id="tom",
        api_token="test-owner-token",  # type: ignore[arg-type]
    )
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    app = create_app(settings=settings, repo=repo, broker=broker)

    captured_calls: list[dict[str, Any]] = []

    def fk_handler(request: httpx.Request) -> httpx.Response:
        captured_calls.append(
            {
                "path": request.url.path,
                "idempotency_key": request.headers.get("Idempotency-Key"),
                "body": json.loads(request.content.decode()) if request.content else {},
            }
        )
        return httpx.Response(200, json={"recorded": True})

    fk_transport = httpx.MockTransport(fk_handler)
    api_transport = httpx.ASGITransport(app=app)
    try:
        async with (
            httpx.AsyncClient(transport=fk_transport, base_url="http://flowkoda.test") as fk_http,
            httpx.AsyncClient(transport=api_transport, base_url="http://koda.test") as client,
        ):
            flowkoda = FlowKodaConnector(
                "http://flowkoda.test",
                client=fk_http,
                use_mcp_discovery=False,
            )
            worker = KodaWorker(
                settings=settings,
                repo=repo,
                broker=broker,
                llm_client=DeterministicMockLLMClient(),
                connectors=[flowkoda],
            )
            await worker.initialize()

            prop = ProposalRecord(
                target_agent="flowkoda",
                action_type="flowkoda.record_approval",
                title="Approve RMA-99",
                rationale="Owner review requested",
                payload={"workflow": "RmaClaimWorkflow", "key": "RMA-99", "action": "APPROVED"},
            )
            await repo.create_proposal(prop)

            res1 = await client.post(
                f"/api/v1/proposals/{prop.id}/approve",
                headers=owner_headers,
                json={"comment": "Looks good"},
            )
            assert res1.status_code == 202

            # Second approval rejected with 409 Conflict
            res2 = await client.post(
                f"/api/v1/proposals/{prop.id}/approve",
                headers=owner_headers,
                json={"comment": "Double click"},
            )
            assert res2.status_code == 409

            await worker.process_once(block_ms=50)
            final = await repo.get_proposal(prop.id)
            assert final is not None
            assert final.status is ProposalStatus.EXECUTED
            assert len(captured_calls) == 1
            assert captured_calls[0]["idempotency_key"] == prop.idempotency_key
            assert captured_calls[0]["body"]["by"] == "tom"
            assert captured_calls[0]["body"]["metadata"]["via"] == "koda"
    finally:
        await repo.close()


async def test_flowkoda_facade_contract_observer_sync_to_overview(
    owner_headers: dict[str, str],
) -> None:
    settings = KodaSettings(
        db_path=":memory:",
        api_token="test-owner-token",  # type: ignore[arg-type]
    )
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    app = create_app(settings=settings, repo=repo, broker=broker)

    def fk_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/health":
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "restate": "ok",
                    "postgres": "ok",
                    "plugins": ["RmaClaimWorkflow"],
                },
            )
        if request.url.path == "/api/v1/workflows":
            return httpx.Response(
                200,
                json={
                    "plugins": ["RmaClaimWorkflow"],
                    "items": [
                        {
                            "workflow": "RmaClaimWorkflow",
                            "key": "RMA-DEMO-HITL-1",
                            "stage": "pending_approval",
                            "customer_message": "untrusted text must be stripped",
                        }
                    ],
                },
            )
        if request.url.path == "/api/v1/approvals/pending":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "workflow": "RmaClaimWorkflow",
                            "key": "RMA-DEMO-HITL-1",
                            "stage": "pending_approval",
                        }
                    ]
                },
            )
        if request.url.path == "/api/v1/audit/verify":
            return httpx.Response(200, json={"valid": True, "entries_checked": 12})
        return httpx.Response(404)

    fk_transport = httpx.MockTransport(fk_handler)
    ck_transport = httpx.MockTransport(lambda _req: httpx.Response(503))
    api_transport = httpx.ASGITransport(app=app)
    try:
        async with (
            httpx.AsyncClient(transport=fk_transport, base_url="http://flowkoda.test") as fk_http,
            httpx.AsyncClient(transport=ck_transport, base_url="http://cleankoda.test") as ck_http,
            httpx.AsyncClient(transport=api_transport, base_url="http://koda.test") as client,
        ):
            observer = KodaObserver(
                repo=repo,
                broker=broker,
                cleankoda=CleanKodaConnector("http://cleankoda.test", client=ck_http),
                flowkoda=FlowKodaConnector("http://flowkoda.test", client=fk_http),
            )
            await observer.sync_snapshots_once()

            ov = (await client.get("/api/v1/overview", headers=owner_headers)).json()
            fk_snap = ov["agents"]["flowkoda"]
            assert fk_snap["health"]["status"] == "ok"
            assert "1 workflow plugin" in fk_snap["health"]["detail"]
            assert fk_snap["summary"]["plugins"] == ["RmaClaimWorkflow"]
            assert len(fk_snap["summary"]["pending_approvals"]) == 1
            assert fk_snap["summary"]["audit_chain"]["valid"] is True
            assert fk_snap["summary"]["audit_chain"]["entries_checked"] == 12
            assert (
                fk_snap["summary"]["workflows"][0]["customer_message"] == "[OMITTED_UNTRUSTED_TEXT]"
            )
    finally:
        await repo.close()
