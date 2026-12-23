# Koda Interface & Contract Design

**Status:** Draft v2 (Phase 0 — `02 · Redis Streams + SSE` Contract Specification)

This document specifies the internal and external interfaces of Koda:
1. Redis Streams & Control Key Topology (`02 · Redis Streams + SSE`)
2. Koda Stateless HTTP + Resumable SSE API
3. Downstream `AgentConnector` protocol and capability scopes
4. CleanKoda Gateway adapter contract (`cleankoda --serve`)
5. FlowKoda adapter contract
6. Action Proposal schema and execution contract
7. Deterministic Observer event and rule contract

---

## 1. Redis Streams & Control Key Topology

Koda uses Redis (or Valkey) Streams as its asynchronous command queue and short-term replayable event buffer, backed by a relational System of Record (SQLite / PostgreSQL) for durable history and post-TTL fallback.

| Redis Key / Stream | Pattern | Producer | Consumer | Retention / Cleanup |
| :--- | :--- | :--- | :--- | :--- |
| `koda:commands` | Work Queue (Consumer Group `koda-workers`) | `koda-api`, `koda-slack`, `koda-observer` (`XADD`) | `koda-worker` (`XREADGROUP` + `XACK`) | `MAXLEN ~ 10000` (sliding window) |
| `koda:events:run:{run_id}` | Per-run replay log | `koda-worker` (`XADD`) | Any `koda-api` SSE bridge, `koda-slack` (`XREAD BLOCK`) | `MAXLEN ~ 2000` + `EXPIRE` (30 min post-completion) |
| `koda:events:cockpit` | Global live cockpit feed | `koda-observer`, `koda-worker` (`XADD`) | Any `koda-api` SSE bridge (`XREAD BLOCK`), `koda-slack` (`XREADGROUP`) | `MAXLEN ~ 10000` (sliding window) |
| `koda:control:run:{run_id}` | Cooperative control signal (`CANCEL`) | `koda-api`, `koda-slack` (`SET`) | Active `koda-worker` (checked between steps & token batches) | `EXPIRE` aligned with run max TTL |
| `koda:dlq` | Dead Letter Queue | `koda-worker` / `XAUTOCLAIM` reclaimer | Ops / Web-UI diagnostics | Retained for inspection & replay |

### Reliability Rules

- **1:1 SSE ID mapping:** Every SSE `id:` frame equals the exact Redis Stream ID (`<ms>-<seq>`). Validate incoming `Last-Event-ID` format strictly before passing to `XREAD`.
- **Backpressure:** Before enqueueing to `koda:commands`, `koda-api` checks `XLEN koda:commands` against `KODA_MAX_QUEUE_DEPTH` and returns `429 Too Many Requests` / `503 Service Unavailable` when overloaded.
- **Token micro-batching:** `koda-worker` uses a `TokenBatcher` (flushing every ~50–80 ms or 6–10 tokens, and immediately on step/terminal boundaries) so LLM streaming never floods Redis with single-token `XADD` calls.
- **Crash recovery (`XAUTOCLAIM`) & guaranteed terminal event:** A periodic reclaimer reclaims idle PEL entries from crashed workers. If `times_delivered > KODA_MAX_RUN_RETRIES`, the entry is moved to `koda:dlq`, the DB run is marked `FAILED`, and a terminal `run.failed` event is written to `koda:events:run:{run_id}` so SSE clients never hang.
- **Keepalive & proxy safety:** Every SSE endpoint sets `Cache-Control: no-cache`, `X-Accel-Buffering: no`, emits `: keepalive\n\n` every 15 s when `XREAD BLOCK` times out, and optionally emits `stream.reconnect` ahead of configured upstream proxy timeouts.

---

## 2. Koda Stateless API (HTTP + Resumable SSE)

All endpoints live under `/api/v1` and require owner authentication (`Authorization: Bearer <token>` or signed `HttpOnly` cookie), except `/api/v1/health`. Web-UI clients use a `fetch`-based SSE client (e.g., `@microsoft/fetch-event-source`) so custom `Authorization` headers and `Last-Event-ID` reconnects work reliably.

### 2.1 Health & System Overview

- `GET /api/v1/health`
  - Returns `koda-api` liveness plus Redis, DB, CleanKoda, and FlowKoda reachability (`ok` / `degraded`).
- `GET /api/v1/overview`
  - Backed by the System of Record (no live blocking calls to slow downstream agents):
    - Connected agent health (`cleankoda`, `flowkoda`) + last sync timestamps
    - Latest CleanKoda tasks/sessions snapshot
    - FlowKoda pending approvals, active workflows, last audit verification result
    - Counts of `PENDING` proposals and recent findings

### 2.2 Global Cockpit SSE Stream

- `GET /api/v1/events`
  - **Headers:** Optional `Last-Event-ID: <redis_stream_id>` (defaults to `$` for live tail after initial `/api/v1/overview` fetch, or replays strictly newer entries when `Last-Event-ID` is provided)
  - **Backed by:** `XREAD BLOCK 15000 STREAMS koda:events:cockpit <cursor>`
  - **Event Types:**
    - `agent.status_changed` — CleanKoda or FlowKoda connection/health state change
    - `cleankoda.event` — normalized event mirrored from `cleankoda --serve`
    - `flowkoda.snapshot` — updated workflow/approval/audit snapshot
    - `observer.finding` — deterministic watchdog finding (and subsequent enrichment update)
    - `proposal.created` — new HITL Action Proposal awaiting owner review
    - `proposal.updated` — proposal transitioned (`APPROVED`, `REJECTED`, `EXPIRED`, `EXECUTED`, `FAILED`)
    - `stream.reconnect` — graceful reconnect hint before proxy timeout

### 2.3 Conversational Sessions & Async Runs

- `GET /api/v1/sessions` — list chat sessions (unified across Web-UI and Slack threads)
- `POST /api/v1/sessions` — create a new chat session
- `GET /api/v1/sessions/{session_id}/messages` — paginated message history (with tool-call summaries and linked proposals)
- `POST /api/v1/sessions/{session_id}/messages`
  - Enforces `XLEN` backpressure, persists a `QUEUED` run in the System of Record (with optional `Idempotency-Key` header), appends the command to `koda:commands`, and returns **`202 Accepted`**:
    ```json
    {
      "run_id": "run_01J...",
      "session_id": "sess_01J...",
      "status": "QUEUED",
      "stream_url": "/api/v1/runs/run_01J.../events"
    }
    ```
- `GET /api/v1/runs/{run_id}/events`
  - **Headers:** Optional `Last-Event-ID: <redis_stream_id>` (defaults to `0-0` so early events emitted before client subscribe are never lost)
  - **Backed by:** `XREAD BLOCK 15000 STREAMS koda:events:run:{run_id} <cursor>`
  - **Event Types:**
    - `run.started` — worker claimed the run
    - `step.started` / `tool.started` / `tool.completed` — read-only connector tool progress
    - `llm.delta` — micro-batched token delta from `TokenBatcher`
    - `proposal.created` — proposal drafted during the run
    - `run.completed` / `run.failed` / `run.cancelled` — terminal events (SSE bridge closes cleanly after emitting)
- `GET /api/v1/runs/{run_id}`
  - Fetches run status, checkpoints, tool summaries, and final assistant output from the System of Record (primary fallback after `koda:events:run:{run_id}` TTL expires).
- `POST /api/v1/runs/{run_id}/cancel`
  - Sets `CANCEL` in `koda:control:run:{run_id}` for cooperative cancellation by `koda-worker`.

### 2.4 Action Proposals (HITL Gate)

- `GET /api/v1/proposals?status=PENDING` — list proposals filtered by status
- `GET /api/v1/proposals/{proposal_id}` — inspect full proposal details, rationale, exact downstream payload, and audit history
- `POST /api/v1/proposals/{proposal_id}/approve`
  - Body: `{ "comment": "optional rationale" }`
  - Atomically transitions `PENDING -> APPROVED` in the System of Record, emits `proposal.updated` on `koda:events:cockpit`, enqueues a `proposal.execute` command onto `koda:commands`, and returns **`202 Accepted`** with `run_id` / execution tracking handle.
- `POST /api/v1/proposals/{proposal_id}/reject`
  - Body: `{ "reason": "optional rationale" }`
  - Atomically transitions `PENDING -> REJECTED` with zero downstream side effects and emits `proposal.updated` on `koda:events:cockpit`.

### 2.5 Watchdog Findings & Briefings (Phase 2)

- `GET /api/v1/findings?acknowledged=false` — list deterministic observer findings (filtered optionally by `acknowledged`)
- `POST /api/v1/findings/{finding_id}/ack` — acknowledge/dismiss a finding and publish an updated `observer.finding` event on `koda:events:cockpit`
- `POST /api/v1/briefings` — trigger an on-demand cross-agent operational briefing (`202 Accepted` with `run_id`, `session_id`, and `stream_url`, subject to `XLEN` backpressure)

---

## 3. Internal Connector Protocol (`AgentConnector`)

Downstream agents integrate via a strict Python `Protocol` separating **autonomous reads** from **HITL-gated writes**.

```python
class ToolScope(StrEnum):
    READ = "read"  # Safe for reactive chat & observer LLM
    PROPOSE_ONLY = "propose_only"  # LLM may draft a proposal, never execute directly
    EXECUTE_APPROVED = "exec_approved"  # Callable ONLY by ProposalExecutor after owner approval
```

Each connector implements:
- `agent_id: str` (e.g., `"cleankoda"`, `"flowkoda"`)
- `async def health() -> AgentHealth`
- `async def snapshot() -> AgentSnapshot` (sanitized summary for dashboard & context)
- `def read_tools() -> list[ToolSpec]` (all strictly `ToolScope.READ`)
- `def supported_proposals() -> list[ProposalActionSpec]` (typed schemas for allowed mutating actions)
- `async def execute_approved_proposal(proposal: ActionProposal, actor: OwnerIdentity) -> ExecutionResult`

### Invariant
The Orchestrator Agent's tool registry MUST ONLY bind:
1. Registered `ToolScope.READ` tools from connectors, and
2. Koda's built-in `create_action_proposal` tool (validated against `supported_proposals()`).

`execute_approved_proposal` is **never** exposed to the LLM tool registry.

---

## 4. CleanKoda Adapter Contract (`cleankoda --serve`)

CleanKoda runs as a standalone **HTTP + Resumable SSE Control-Plane Gateway** (`cleankoda --serve --host 127.0.0.1 --port 8000`).

### 4.1 Verified Connection & Resumability Model

- **Configuration:**
  - `KODA_CLEANKODA_BASE_URL` (default `http://127.0.0.1:8000`)
  - `KODA_CLEANKODA_API_TOKEN` (optional `Authorization: Bearer <token>` matching `CLEANKODA_API_TOKEN`)
- **Verified Routes (from `cleankoda/src/cleankoda/control_plane/api/app.py`):**
  - `GET /health` — readiness probe (`status`, `version`, `backend`, `isolation_level`, `network_policy`, `pool`)
  - `GET /api/v1/tasks` — list recent `TaskSnapshot` records (`?limit=50`)
  - `GET /api/v1/tasks/{task_id}` — detailed `TaskSnapshot` (`status`, `output_text`, `added_files`, `modified_files`, `deleted_files`, `unified_diff`, `sandbox_destroyed`)
  - `GET /api/v1/tasks/{task_id}/stream` — **per-task Resumable SSE** (`Last-Event-ID: <seq>` or `?after_seq=<seq>`)
  - `GET /api/v1/pool` — live `PoolStats` (`warm_ready`, `active_assigned`, `warm_claims`, `cold_boots`)
  - `GET /api/v1/audit` — recent Policy Engine `ALLOW`/`DENY` audit records (`?limit=50&sandbox_id=...`)
  - `POST /api/v1/tasks` (`202 Accepted`, HITL proposal execution only) — body `{prompt, seed_files, provider, model, max_tool_iterations}`
  - `POST /api/v1/tasks/{task_id}/cancel` (HITL proposal execution only)
- **Resumable Per-Task SSE Ingestion (inside `koda-observer`):**
  - `koda-observer` syncs CleanKoda health, tasks, pool stats, and policy audit entries, and attaches a per-task Resumable SSE follower to active tasks (`/api/v1/tasks/{task_id}/stream`).
  - Every processed SSE `id` is durably persisted in Koda's `stream_cursors` table (`source = "cleankoda:task:{task_id}"`).
  - On reconnect, `koda-observer` passes `Last-Event-ID: <persisted_cursor>` and deduplicates any overlapping event IDs.
  - Normalized CleanKoda events are published onto `koda:events:cockpit`.

### 4.2 Capability Mapping

| Scope | Capability | Purpose in Koda |
| :--- | :--- | :--- |
| `READ` | `cleankoda.health` | Gateway liveness, isolation level, and backend status |
| `READ` | `cleankoda.list_tasks` | List active, queued, completed, or failed coding tasks |
| `READ` | `cleankoda.get_task` | Detailed `TaskSnapshot`, harvested files, and unified diff |
| `READ` | `cleankoda.get_pool_stats` | Warm Pool and sandbox lifecycle telemetry |
| `READ` | `cleankoda.list_audit` | Recent Control Plane Policy Engine `ALLOW`/`DENY` records |
| `PROPOSE_ONLY` | `cleankoda.create_task` | Propose submitting a new coding task (`prompt`, optional `seed_files`, `provider`, `model`) |
| `PROPOSE_ONLY` | `cleankoda.cancel_task` | Propose cancelling a running coding task (`task_id`) |

---

## 5. FlowKoda Adapter Contract

FlowKoda is a durable business-workflow engine (Restate + PostgreSQL + hash-chained audit trail).

### 5.1 Transport Options (Hybrid REST + Scoped MCP)

The `FlowKodaConnector` talks to FlowKoda's local Read/Control HTTP Facade & Scoped MCP Gateway (default `http://127.0.0.1:8788`, binding localhost / internal Podman network):

- **Deterministic Observer (`koda-observer`):** Uses stateless REST routes (`GET /health`, `/api/v1/workflows`, `/api/v1/approvals/pending`, `/api/v1/audit/verify`) for reliable health probes and typed watchdog rules.
- **Worker LLM & Proposal Execution (`koda-worker`):** Dynamically discovers FlowKoda capabilities via FlowKoda's scoped Streamable HTTP MCP endpoints (`/mcp/read`, `/mcp/submit`, `/mcp/hitl`) when `KODA_FLOWKODA_MCP_ENABLED=true`, with graceful fallback to REST when FlowKoda is offline or running a REST-only build.
  - Tools discovered from `/mcp/read` are registered strictly as `ToolScope.READ` in `SafeToolRegistry` (with client- and server-side untrusted-field stripping).
  - Tools discovered from `/mcp/submit` and `/mcp/hitl` are **never** exposed as directly callable LLM tools; they are translated into HITL-gated `ProposalActionSpec` entries (fail-closed risk: `HIGH` for destructive/HITL tools, `MEDIUM` otherwise) and executed only by `ProposalExecutor` with Koda-injected `OwnerIdentity` and `Idempotency-Key`.
- **External AI Agents:** May connect directly to FlowKoda's default Streamable HTTP `/mcp` endpoint or `flowkoda mcp --scope read-submit` (stdio), which exposes `READ` + `submit_workflow` while strictly excluding `record_approval`.
- **Full HTTP JSON & Scoped MCP Contract:** See [docs/contracts/flowkoda-facade.md](contracts/flowkoda-facade.md) for exact routes, MCP scopes, request/response schemas, `Idempotency-Key` headers, and untrusted-text rules.

### 5.2 Capability Mapping

| Scope | Capability | Purpose in Koda |
| :--- | :--- | :--- |
| `READ` | `flowkoda.list_workflows` | List registered workflow plugins and active/recent workflow instances |
| `READ` | `flowkoda.get_workflow_status` | Sanitized workflow state (`stage`, `policy_decision`, `reason_codes`, timestamps) |
| `READ` | `flowkoda.list_pending_approvals` | All workflows currently blocked in HITL `pending_approval` with age/SLA |
| `READ` | `flowkoda.query_audit_events` | Recent audit entries (failures, saga compensations, approvals) |
| `READ` | `flowkoda.verify_audit_chain` | Run hash-chain integrity check (`verify-audit`) |
| `READ` | `flowkoda.get_budget_usage` | Current LLM spend vs. configured FlowKoda budgets |
| `PROPOSE_ONLY` | `flowkoda.record_approval` | Propose forwarding the owner's `APPROVED` / `REJECTED` decision for a pending workflow key (`by: <owner_id>`, metadata `via: koda`) |
| `PROPOSE_ONLY` | `flowkoda.submit_workflow` | Propose starting a workflow run with validated JSON payload |

### 5.3 Untrusted Data Isolation Rule

`flowkoda.get_workflow_status` and `flowkoda.list_pending_approvals` MUST strip or redact untrusted external free-text fields (such as raw `customer_message`) by default. If the owner explicitly asks to inspect raw message content in interactive chat, Koda wraps it in an explicit untrusted-data delimiter and keeps all mutating execution behind the Proposal HITL gate.

---

## 6. Action Proposal Schema

```json
{
  "id": "prop_01J...",
  "idempotency_key": "koda:prop_01J...",
  "status": "PENDING",
  "source": "observer | chat",
  "session_id": "sess_01J...",
  "finding_id": "find_01J...",
  "target_agent": "cleankoda | flowkoda",
  "action_type": "cleankoda.create_task | cleankoda.cancel_task | flowkoda.record_approval | flowkoda.submit_workflow",
  "risk_level": "low | medium | high",
  "title": "Approve FlowKoda RMA-DEMO-HITL-1",
  "rationale": "VIP customer warranty claim waiting 4h20m; policy requires 4-eyes approval.",
  "payload": {
    "workflow": "RmaClaimWorkflow",
    "key": "RMA-DEMO-HITL-1",
    "action": "APPROVED",
    "comment": "Approved by owner via Koda"
  },
  "created_at": "2026-12-22T09:00:00Z",
  "expires_at": "2026-12-23T09:00:00Z",
  "decided_by": null,
  "decided_via": null,
  "decided_at": null,
  "execution_result": null
}
```

### Proposal Execution Rules

1. **Validation before enqueue:** Every proposal payload is validated against a strict Pydantic schema registered for `(target_agent, action_type)`. Unknown action types or extra unvalidated fields are rejected.
2. **Atomic transition:** `approve` performs a single conditional DB update (`WHERE id = :id AND status = 'PENDING' AND expires_at > now()`) before enqueueing `proposal.execute` onto `koda:commands`.
3. **Idempotent worker execution:** `ProposalExecutor` in `koda-worker` checks DB status (`APPROVED`) and passes `idempotency_key` to the downstream connector so `XAUTOCLAIM` retries never execute a side effect twice.
4. **Channel sync:** Every proposal creation and state transition emits `proposal.created` / `proposal.updated` on `koda:events:cockpit` so both Web-UI and Slack reflect the latest state.

---

## 7. Deterministic Observer Contract

`koda-observer` runs deterministic Python checks on two triggers:
- **Event-driven:** Incoming CleanKoda SSE events (task failed, test suite failed, task awaiting input, idle/stall timer exceeded).
- **Scheduled:** Periodic ticks (e.g., every 60s–300s) for FlowKoda checks and connector health heartbeats.

### Initial Rule Set (Phase 2)

| Rule ID | Source | Deterministic Condition | Default Severity |
| :--- | :--- | :--- | :--- |
| `ck.task_failed` | CleanKoda SSE | Task transitions to `failed` or `error` | `warning` |
| `ck.task_stalled` | CleanKoda SSE + Timer | Active task emits no progress event for > N minutes | `warning` |
| `ck.tests_red` | CleanKoda SSE | Completed coding iteration with failing tests | `info` / `warning` |
| `ck.gateway_down` | CleanKoda Health | SSE connection lost beyond reconnect grace window | `critical` |
| `fk.approval_overdue` | FlowKoda Poll | Workflow in `pending_approval` longer than SLA threshold | `warning` |
| `fk.saga_compensated` | FlowKoda Poll | Workflow triggered Saga compensation rollback | `warning` |
| `fk.terminal_error` | FlowKoda Poll | Workflow ended in `TerminalError` | `critical` |
| `fk.audit_chain_broken` | FlowKoda Poll | `verify-audit` reports mismatch or error | `critical` |
| `fk.budget_threshold` | FlowKoda Poll | LLM budget usage >= 80% | `warning` |

### Deduplication & LLM Escalation

- Every rule produces a deterministic `dedupe_key` (e.g., `fk.approval_overdue:RmaClaimWorkflow:RMA-DEMO-HITL-1`) with a configurable cooldown to prevent alert storms.
- When a new (non-suppressed) `Finding` is persisted:
  1. `koda-observer` publishes `observer.finding` onto `koda:events:cockpit` immediately (even if the LLM is unavailable or over budget).
  2. If LLM enrichment is enabled and within the daily observer budget, `koda-observer` enqueues a **read-only** `finding.enrich` job onto `koda:commands` for `koda-worker` to attach a concise explanation and optional `PENDING` Action Proposal.
  3. Both Web-UI and `koda-slack` consume `koda:events:cockpit` to render and update the alert/proposal card.
