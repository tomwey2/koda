"""End-to-end offline tests for Phase 2 Watchdog, Auto-Proposals, Enrichment & Briefings."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import httpx

from koda.api.app import create_app
from koda.config import KodaSettings
from koda.connectors.cleankoda import CleanKodaConnector
from koda.connectors.flowkoda import FlowKodaConnector
from koda.domain.models import ProposalStatus, RunStatus, utc_now
from koda.llm.client import DeterministicMockLLMClient
from koda.observer.rules import ObserverRuleConfig
from koda.observer.runner import KodaObserver
from koda.storage.repository import KodaRepository
from koda.streams.broker import InMemoryStreamBroker
from koda.worker.runner import KodaWorker


async def test_phase2_watchdog_finding_dedupe_proposal_enrichment_and_hitl_approval() -> None:
    settings = KodaSettings(
        db_path=":memory:",
        owner_id="tom",
        api_token="phase2-token",  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer phase2-token"}
    repo = KodaRepository(":memory:")
    await repo.initialize()
    broker = InMemoryStreamBroker()
    app = create_app(settings=settings, repo=repo, broker=broker)

    overdue_since = (utc_now() - timedelta(minutes=40)).isoformat()
    fk_approve_calls: list[dict[str, Any]] = []

    def fk_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "ok", "plugins": ["RmaClaimWorkflow"]})
        if request.url.path == "/api/v1/workflows":
            return httpx.Response(
                200,
                json={
                    "plugins": ["RmaClaimWorkflow"],
                    "items": [
                        {
                            "workflow": "RmaClaimWorkflow",
                            "key": "RMA-WATCH-1",
                            "stage": "pending_approval",
                            "waiting_since": overdue_since,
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
                            "key": "RMA-WATCH-1",
                            "stage": "pending_approval",
                            "policy_decision": "REQUIRE_APPROVAL",
                            "reason_codes": ["AMOUNT_EXCEEDS_AUTO_LIMIT"],
                            "waiting_since": overdue_since,
                        }
                    ]
                },
            )
        if request.url.path == "/api/v1/audit/verify":
            return httpx.Response(200, json={"valid": True, "entries_checked": 10})
        if request.url.path == "/api/v1/workflows/RmaClaimWorkflow/RMA-WATCH-1/approve":
            fk_approve_calls.append(
                {
                    "idempotency_key": request.headers.get("Idempotency-Key"),
                    "body": json.loads(request.content.decode()),
                }
            )
            return httpx.Response(200, json={"recorded": True})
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
            flowkoda = FlowKodaConnector("http://flowkoda.test", client=fk_http)
            cleankoda = CleanKodaConnector("http://cleankoda.test", client=ck_http)

            observer = KodaObserver(
                repo=repo,
                broker=broker,
                cleankoda=cleankoda,
                flowkoda=flowkoda,
                cooldown_seconds=1800,
                rule_config=ObserverRuleConfig(approval_sla_minutes=15),
                enrich_with_llm=True,
            )
            worker = KodaWorker(
                settings=settings,
                repo=repo,
                broker=broker,
                llm_client=DeterministicMockLLMClient(),
                connectors=[cleankoda, flowkoda],
            )
            await worker.initialize()

            # 1. Unauthenticated access to Phase 2 routes is rejected
            assert (await client.get("/api/v1/findings")).status_code == 401
            assert (await client.post("/api/v1/briefings", json={})).status_code == 401

            # 2. First observer sync triggers overdue approval finding + PENDING proposal
            created_1 = await observer.sync_snapshots_once()
            assert len(created_1) == 1
            assert created_1[0].rule_id == "fk.approval_overdue"

            # 3. Second sync within cooldown produces ZERO duplicates
            created_2 = await observer.sync_snapshots_once()
            assert created_2 == []

            findings_res = await client.get(
                "/api/v1/findings?acknowledged=false",
                headers=headers,
            )
            assert findings_res.status_code == 200
            findings = findings_res.json()
            assert len(findings) == 1
            finding_id = findings[0]["id"]

            proposals_res = await client.get("/api/v1/proposals?status=PENDING", headers=headers)
            assert proposals_res.status_code == 200
            proposals = proposals_res.json()
            assert len(proposals) == 1
            proposal_id = proposals[0]["id"]
            assert proposals[0]["source"] == "observer"
            assert proposals[0]["finding_id"] == finding_id

            # 4. Worker processes FINDING_ENRICH strictly read-only (zero FlowKoda writes!)
            assert await worker.process_once(block_ms=50) == 1
            assert fk_approve_calls == []

            enriched = (await client.get("/api/v1/findings", headers=headers)).json()[0]
            assert enriched["summary"]

            # 5. Owner approves proposal via API -> worker executes with owner identity & via:koda
            approve_res = await client.post(
                f"/api/v1/proposals/{proposal_id}/approve",
                headers=headers,
                json={"comment": "Approved in Cockpit"},
            )
            assert approve_res.status_code == 202
            assert await worker.process_once(block_ms=50) == 1

            final_prop = (
                await client.get(f"/api/v1/proposals/{proposal_id}", headers=headers)
            ).json()
            assert final_prop["status"] == ProposalStatus.EXECUTED.value
            assert len(fk_approve_calls) == 1
            assert fk_approve_calls[0]["body"]["by"] == "tom"
            assert fk_approve_calls[0]["body"]["metadata"]["via"] == "koda"

            # 6. Owner acknowledges finding
            ack_res = await client.post(f"/api/v1/findings/{finding_id}/ack", headers=headers)
            assert ack_res.status_code == 200
            assert ack_res.json()["acknowledged"] is True
            remaining = (
                await client.get("/api/v1/findings?acknowledged=false", headers=headers)
            ).json()
            assert remaining == []

            # 7. On-demand Briefing enqueues and completes cleanly
            brief_res = await client.post(
                "/api/v1/briefings",
                headers=headers,
                json={"focus": "FlowKoda approvals"},
            )
            assert brief_res.status_code == 202
            brief_run_id = brief_res.json()["run_id"]
            assert await worker.process_once(block_ms=50) == 1
            brief_run = (await client.get(f"/api/v1/runs/{brief_run_id}", headers=headers)).json()
            assert brief_run["status"] == RunStatus.COMPLETED.value
            assert brief_run["output_text"]
    finally:
        await repo.close()
