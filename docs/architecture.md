# Koda Architecture Specification

**Status:** Draft v2 (Phase 0 — Architecture & Contracts)  
**Scope:** Single-owner personal Control Plane, Assistant, and Watchdog orchestrating **CleanKoda** (coding agent) and **FlowKoda** (business-workflow engine).

---

## 1. Architecture Pattern & The Koda Triad

Following the **Two-Layer Separation Principle**, Koda cleanly separates its agent control flow from its system & infrastructure architecture:

- **System & Infrastructure Layer:** **`02 · Redis Streams + SSE`** (Stateless API/SSE Bridge + Redis/Valkey Streams + Async Worker Pool + Persistent System of Record) combined with **Hexagonal Architecture (Ports & Adapters)**.
- **Control Flow Layer:** **Orchestrator-Worker / Supervisor** (reactive assistant across CleanKoda & FlowKoda) + **Deterministic Rules Engine** (proactive watchdog) + **HITL Command Gate** (typed Action Proposals).

Together with CleanKoda and FlowKoda, this forms a clean architectural triad:

| System | Infrastructure Pattern | Core Problem Solved | System of Record |
| :--- | :--- | :--- | :--- |
| **CleanKoda** | **Control Plane + MicroVM Sandbox** (`06`) | Isolated code execution, testing, and filesystem mutation | Git repo + sandbox runs |
| **FlowKoda** | **Durable Execution — Restate + Saga** (`03`) | Crash-resilient, multi-day deterministic business workflows & HITL | Restate journal + PostgreSQL + audit chain |
| **Koda** | **Redis Streams + SSE** (`02`) | Stateless multi-channel cockpit, gapless live streaming, decoupled worker/observer execution & cross-agent supervision | Koda DB (sessions, runs, proposals, cursors, audit log) |

---

## 2. Vision & The Golden Boundary

Koda is the conversational **Control Plane / Chief of Staff** sitting above specialized execution planes:

- **CleanKoda** owns sandboxed software engineering and exposes an HTTP + Resumable SSE Control-Plane Gateway (`cleankoda --serve`).
- **FlowKoda** owns deterministic business workflows (Restate durable execution, PostgreSQL state, policy engine, saga compensation, hash-chained audit trail, HITL approvals).
- **Koda** owns cross-agent observability, conversational Q&A, proactive deterministic monitoring, and human-in-the-loop (HITL) orchestration across both worlds.

### Non-Negotiable Boundary ("The Golden Boundary")

Koda MUST NEVER erode the determinism, sandboxing, or compliance guarantees of its downstream agents:

1. **No direct code execution:** Koda does not edit source repositories, run arbitrary shell commands on target projects, or bypass CleanKoda's sandbox.
2. **No direct business/ERP side effects:** Koda does not write to ERP systems, evaluate authoritative business policy, or bypass FlowKoda's Restate workflows.
3. **No autonomous approvals or mutating writes:** In v1, Koda operates strictly in **Observe -> Evaluate -> Propose (HITL)** mode. Every mutating action on CleanKoda or FlowKoda is emitted as a typed **Action Proposal** requiring explicit owner approval before execution.
4. **Human identity preservation:** When the owner approves a FlowKoda HITL gate via Koda, Koda acts strictly as an authenticated proxy and records the owner's identity (e.g., `approved_by: <owner_id>`, metadata `via: koda`), never approving as an autonomous bot identity.

---

## 3. System Topology (`02 · Redis Streams + SSE`)

```mermaid
flowchart LR
    subgraph Clients["Owner Channels"]
        WebUI["Koda Web-UI Cockpit<br/>React + Vite + TS<br/>(REST + fetch-event-source)"]
        Slack["Slack Adapter<br/>(Bolt Socket Mode<br/>Owner Allowlist)"]
    end

    subgraph API["Stateless API / SSE Bridge (koda-api)"]
        REST["FastAPI REST<br/>POST /runs · /proposals · /cancel<br/>(202 Accepted + XLEN Backpressure)"]
        SSE["Stateless SSE Bridge<br/>GET /events · /runs/{id}/events<br/>(Last-Event-ID + :keepalive)"]
    end

    subgraph Redis["Redis / Valkey Streams (Broker & Replay Buffer)"]
        CMD[("koda:commands<br/>(Work Queue)")]
        RUN_EVT[("koda:events:run:{id}<br/>(Per-Run Replay + TTL)")]
        COCKPIT_EVT[("koda:events:cockpit<br/>(Global Live Feed)")]
        CTRL[("koda:control:run:{id}<br/>(Cancel Signal)")]
        DLQ[("koda:dlq<br/>(Dead Letter Queue)")]
    end

    subgraph Runtime["Decoupled Background Services"]
        Worker["AI Worker Pool (koda-worker)<br/>XREADGROUP · TokenBatcher<br/>LLM Router · XAUTOCLAIM<br/>ProposalExecutor"]
        Observer["Deterministic Observer (koda-observer)<br/>CleanKoda Resumable SSE Client<br/>FlowKoda Scheduled Checks<br/>Zero-LLM Rule Engine"]
    end

    subgraph SoR["Persistent System of Record"]
        DB[("SQLite / PostgreSQL<br/>Sessions · Runs · Proposals<br/>Findings · Cursors · Audit Log")]
    end

    subgraph Agents["Downstream Execution Planes"]
        CK["CleanKoda<br/>(cleankoda --serve<br/>HTTP + Resumable SSE)"]
        FK["FlowKoda<br/>(Restate + PG + Audit)"]
    end

    WebUI -- "REST (202) / Cancel" --> REST
    SSE -- "Resumable SSE" --> WebUI
    Slack -- "Commands & Approvals" --> CMD
    COCKPIT_EVT -- "Findings & Proposal Updates" --> Slack
    RUN_EVT -- "Run Replies" --> Slack

    REST -- "XADD" --> CMD
    REST -- "SET CANCEL" --> CTRL
    REST -- "Persist QUEUED / Auth" --> DB

    CMD -- "XREADGROUP / XACK" --> Worker
    CTRL -. "Cancel Check" .-> Worker
    Worker -- "XADD (TokenBatcher / State)" --> RUN_EVT
    Worker -- "XADD (Proposal Updates)" --> COCKPIT_EVT
    Worker -. "Retries > MAX" .-> DLQ
    Worker -- "Checkpoints, Proposals, Audit" --> DB

    RUN_EVT -- "XREAD BLOCK" --> SSE
    COCKPIT_EVT -- "XREAD BLOCK" --> SSE
    DB -. "Fallback GET / Auth" .-> SSE

    Observer -- "XADD (Findings, Snapshots)" --> COCKPIT_EVT
    Observer -- "XADD (Enrichment / Briefing)" --> CMD
    Observer -- "Persist Cursor & Findings" --> DB

    Worker -- "Read Tools & Approved Exec" --> CK
    Worker -- "Read Tools & Approved Exec" --> FK
    Observer -- "Resumable SSE (Last-Event-ID)" --> CK
    Observer -- "Deterministic Checks" --> FK
```

### Runtime Process Boundaries

Each process has a single, clear responsibility (runnable via dedicated CLI entrypoints `koda api`, `koda worker`, `koda observer`, `koda slack` and orchestrated via `compose.yaml`):

| Service | State | Responsibilities |
| :--- | :--- | :--- |
| **`koda-api`** | **Stateless** | Owner AuthN/AuthZ, input validation, `XLEN` backpressure, serving static Web-UI SPA, enqueueing commands (`202 Accepted`), translating Redis Stream entries into Resumable SSE frames (`Last-Event-ID`, `X-Accel-Buffering: no`, `: keepalive`). Can restart anytime without interrupting running jobs or losing stream events. |
| **`koda-worker`** | Stateful per run | Consumer group over `koda:commands` (`XREADGROUP`/`XACK`), runs Orchestrator LLM turns with read-only tools + `TokenBatcher`, cooperative cancellation via `koda:control:run:{id}`, `XAUTOCLAIM` crash recovery & `koda:dlq` handling, and executes human-approved proposals via `ProposalExecutor`. |
| **`koda-observer`** | Stateful cursor (in DB) | Deterministic watchdog loop (zero LLM polling). Maintains a persistent resumable SSE connection to `cleankoda --serve` (persisting `Last-Event-ID` in DB), runs periodic deterministic FlowKoda checks, evaluates pure Python rules, publishes to `koda:events:cockpit`, and enqueues bounded LLM enrichment/briefing jobs onto `koda:commands`. |
| **`koda-slack`** | Thin adapter | Slack Bolt `AsyncApp` (Socket Mode, zero inbound ports). Enforces owner allowlist, enqueues chat prompts and proposal decisions, and consumes Redis Streams to deliver replies, briefings, and live-updated interactive Block Kit cards. |
| **Redis / Valkey** | Ephemeral broker | Command queue, per-run and global replayable event streams (strict `MAXLEN` & TTLs), cooperative cancel keys, and DLQ. |
| **SQLite / PostgreSQL** | **System of Record** | Durable storage for sessions, runs, messages, checkpoints, proposals, findings, downstream stream cursors, cost accounting, and append-only audit logs. Serves as fallback once Redis stream TTLs expire. |

---

## 4. Core Architectural Principles

### 4.1 Asynchronous Request-Reply & Gapless Resumable SSE

- Every chat turn, briefing, or approved proposal execution is enqueued asynchronously (`POST` -> `202 Accepted` with `run_id` and `stream_url`) onto `koda:commands`.
- Every SSE `id` maps 1:1 to a **Redis Stream ID** (`<ms>-<seq>`).
- Opening an SSE stream *after* a worker has already started never drops early events (`XREAD` from `0-0` replays everything from the start of `koda:events:run:{run_id}`).
- Reconnecting after a browser refresh, laptop sleep, network switch, or `koda-api` restart passes `Last-Event-ID`, resuming gaplessly from the next stream entry.
- If a Redis per-run stream TTL has already expired, clients fall back cleanly to `GET /api/v1/runs/{run_id}` backed by the persistent System of Record.

### 4.2 Reactive Assistant vs. Proactive Deterministic Observer

1. **Reactive Mode (Chat & On-Demand Inspection):**
   - Triggered by an authenticated owner prompt in Web-UI or Slack (`koda:commands`).
   - `koda-worker` runs the Orchestrator Agent with **read-only tools** across CleanKoda and FlowKoda, micro-batching LLM deltas via `TokenBatcher` (e.g., 50–80 ms / 6–10 tokens) to `koda:events:run:{run_id}`.
   - State-changing requests create a typed `PENDING` **Action Proposal** rather than mutating downstream agents directly.

2. **Proactive Mode (Deterministic Watchdog & Briefings):**
   - **Never run an LLM in a polling loop.**
   - `koda-observer` consumes CleanKoda SSE push events and periodic FlowKoda snapshots, evaluating pure Python rules with deterministic `dedupe_key` cooldowns.
   - Findings are published immediately to `koda:events:cockpit` (even if the LLM is unavailable or over budget). Only when a new finding triggers (or a scheduled briefing fires) does the observer enqueue a bounded, **read-only** LLM enrichment job onto `koda:commands`.

### 4.3 Human-in-the-Loop Proposal State Machine

Why Koda does **not** need its own Durable Execution engine for proposals: multi-day business-process durability and sagas already live in FlowKoda (`03`). A Koda Action Proposal is a persistent record in Koda's System of Record (`PENDING` with TTL and `idempotency_key`), not a suspended workflow call stack.

```text
                ┌──────────────┐
                │   PENDING    │
                └──┬────┬────┬─┘
      owner        │    │    │  TTL elapsed
      rejects      │    │    │  (default: 24h)
        ┌──────────┘    │    └──────────┐
        ▼               │ owner         ▼
  ┌──────────┐          │ approves ┌─────────┐
  │ REJECTED │          ▼          │ EXPIRED │
  └──────────┘     ┌──────────┐    └─────────┘
                   │ APPROVED │  (enqueues exec command on koda:commands)
                   └──┬────┬──┘
           connector  │    │  connector
           succeeds   │    │  fails
             ┌────────┘    └────────┐
             ▼                      ▼
       ┌──────────┐           ┌──────────┐
       │ EXECUTED │           │  FAILED  │
       └──────────┘           └──────────┘
```

- Approving or rejecting in Slack or Web-UI performs an atomic conditional DB transition (`PENDING -> APPROVED/REJECTED`), emits `proposal.updated` onto `koda:events:cockpit`, and keeps both channels synchronized.

---

## 5. Security & Trust Model

### 5.1 Single-Owner Authentication (v1)

- **Network exposure:** `koda-api` binds to `127.0.0.1` by default (accessible remotely via Tailscale / WireGuard / SSH tunnel or an authenticated reverse proxy). Slack uses **Socket Mode** (zero inbound ports).
- **Web-UI / API Auth:** Owner-configured secret token (`Authorization: Bearer` via `fetch`-based SSE client) or `HttpOnly` signed session cookie protecting all `/api/v1/*` routes except `/api/v1/health`.
- **Slack Auth:** Strict `KODA_SLACK_OWNER_USER_ID` allowlist enforced at Bolt middleware before any event, command, or interactive button callback is processed.

### 5.2 Cross-Agent Prompt Injection Defense

1. **Sanitized metadata by default:** FlowKoda read connectors return structured operational metadata (`stage`, `policy_decision`, `reason_codes`, timestamps) by default. Raw external text (`customer_message`, etc.) is omitted unless explicitly requested and wrapped as untrusted data.
2. **Zero autonomous write tools:** The LLM tool registry contains ONLY `ToolScope.READ` tools and `create_action_proposal`. `execute_approved_proposal` is never exposed to any LLM.
3. **Human confirmation gate:** Every proposal displays target agent, action type, rationale, and exact payload parameters before execution.
4. **Hard budget & loop caps:** Strict max-tool-calls per run, token limits, daily observer cost ceilings, and `XLEN` queue backpressure.

### 5.3 Auditability & Failure Resilience

- Append-only `audit_log` in the System of Record captures owner commands, tool invocations, observer findings, proposal transitions, and execution outcomes (secrets redacted).
- Worker crash recovery uses Redis Streams `XAUTOCLAIM`; jobs exceeding `MAX_RETRIES` move to `koda:dlq`, update the DB record to `FAILED`, and emit a terminal `run.failed` event so waiting SSE clients never hang.

---

## 6. Technology Stack

| Layer | Choice | Rationale |
| :--- | :--- | :--- |
| **Language & Runtime** | Python 3.12+ (`uv`) | Consistent with FlowKoda and the `02` reference architecture |
| **API / SSE Bridge** | FastAPI + Uvicorn (stateless async) | Native async HTTP/SSE, `X-Accel-Buffering: no`, clean OpenAPI |
| **Stream Broker** | Redis 7 / Valkey (`redis.asyncio`) | Durable work queue (`XREADGROUP`/`XAUTOCLAIM`) + resumable SSE replay buffer |
| **System of Record** | SQLite (`aiosqlite`) / PostgreSQL (`asyncpg`) via async SQLAlchemy | Zero-ops local dev with seamless PostgreSQL production path |
| **Slack Integration** | `slack-bolt` (AsyncApp, Socket Mode) | Zero inbound ports, interactive Block Kit proposal cards |
| **Web-UI** | React + Vite + TypeScript + `fetch`-based SSE | Supports Bearer auth headers + `Last-Event-ID` reconnects; served statically by `koda-api` |
| **LLM Abstraction** | Provider-agnostic `LLMClient` protocol (Anthropic, Gemini, OpenAI, local) | Model profiles (fast triage vs. deep chat) + strict budget accounting |
| **Downstream Client** | `httpx` + `httpx-sse` (resumable cursor) | Async HTTP + reconnectable SSE client against `cleankoda --serve` |
| **Quality Tooling** | `ruff`, `pyrefly` / `mypy`, `pytest` + `pytest-asyncio` | Strict typing, linting, offline-first tests (fake Redis/connectors/LLM) |

---

## 7. Repository Layout (Planned)

```text
koda/
├── AGENTS.md                  # Engineering invariants & agent rules
├── README.md                  # Project overview & quickstart
├── pyproject.toml             # Python project config (uv, ruff, pytest)
├── compose.yaml               # Local Redis/Valkey + Koda services (Podman/Docker)
├── docs/
│   ├── architecture.md        # This document
│   └── interfaces.md          # API, Redis Streams, SSE, Connector & Proposal contracts
├── src/koda/
│   ├── cli.py                 # Entrypoints: koda api | worker | observer | slack
│   ├── config.py              # Pydantic Settings (env-driven)
│   ├── domain/                # Typed models (Run, Session, Finding, Proposal, Events)
│   ├── streams/               # Redis Streams client, key schemas, TokenBatcher, XAUTOCLAIM
│   ├── storage/               # Async repository (SQLite/PostgreSQL System of Record)
│   ├── llm/                   # Provider-agnostic LLM client & budget guard
│   ├── connectors/
│   │   ├── base.py            # AgentConnector protocol & scoped tool registry
│   │   ├── cleankoda.py       # HTTP + Resumable SSE client for cleankoda --serve
│   │   └── flowkoda.py        # FlowKoda status/approval/audit adapter
│   ├── api/                   # Stateless FastAPI REST + SSE Bridge (koda-api)
│   ├── worker/                # Consumer-group worker & ProposalExecutor (koda-worker)
│   ├── observer/              # Deterministic watchdog & rule engine (koda-observer)
│   ├── agent/                 # Conversational orchestrator & prompt guards
│   └── channels/
│       └── slack.py           # Slack Socket Mode adapter & Block Kit renderers (koda-slack)
├── web/                       # React + Vite + TypeScript Cockpit SPA
└── tests/
    ├── unit/                  # Pure domain, observer, proposal, TokenBatcher, security tests
    └── integration/           # Offline fake/in-memory Redis, mock CleanKoda SSE & FlowKoda tests
```

---

## 8. Phased Implementation Roadmap

### Phase 0 — Architecture & Contracts (Current)
- Finalize `docs/architecture.md`, `docs/interfaces.md`, and `AGENTS.md` on the **`02 · Redis Streams + SSE`** foundation.
- Verify concrete `cleankoda --serve` and `flowkoda` endpoint/event contracts.

### Phase 1 — Core Foundation & Read-Only Cockpit (MVP)
- Scaffold Python backend (`uv`, `compose.yaml` with Redis/Valkey, async DB System of Record, Redis Streams layer with `TokenBatcher`, `XAUTOCLAIM`, `DLQ`, `XLEN` backpressure) and React/Vite Web-UI shell.
- Implement stateless `koda-api` (REST `202 Accepted` + Resumable SSE `/api/v1/events` & `/api/v1/runs/{id}/events` + fallback `GET /api/v1/runs/{id}` + cooperative cancel).
- Implement `koda-worker` with provider-agnostic LLM orchestrator and **read-only tools**.
- Implement `CleanKodaConnector` (HTTP status + resumable SSE stream ingestion with persisted `Last-Event-ID`) and `FlowKodaConnector` (read-only status, pending approvals, audit verification).
- Deliver working **Web-UI** (live status dashboard + streaming chat with gapless reconnect) and **Slack Socket Mode** (`koda-slack` DM Q&A).
- Full offline test suite (fake/in-memory stream broker + mock CleanKoda SSE gateway + mock FlowKoda + mock LLM).

### Phase 2 — Proactive Deterministic Observer & Proposal Inbox
- Implement `koda-observer` deterministic rules (stuck CleanKoda tasks, failing tests, FlowKoda overdue approvals, saga rollbacks, audit verification failures, budget alerts).
- Implement `ProposalService` & `ProposalExecutor` (`PENDING -> APPROVED/REJECTED/EXPIRED -> EXECUTED/FAILED`) with idempotency and audit trail.
- Surface findings & proposals synchronously in Slack (interactive Approve/Reject Block Kit cards) and Web-UI (Proposal Inbox).
- Add scheduled briefings enqueued onto `koda:commands`.

### Phase 3 — Controlled Cross-Agent Orchestration (Meta-Loops)
- Enable approved proposal execution against CleanKoda (dispatch coding task with structured spec) and FlowKoda (proxy human approval with verified owner identity, submit workflow).
- Support end-to-end meta-workflows:
  - *Incident -> Fix Proposal:* FlowKoda workflow error detected -> Koda correlates context -> proposes a scoped CleanKoda bugfix + regression test task.
  - *Conversational Workflow Design:* Owner describes a new business process -> Koda drafts a FlowKoda plugin spec -> proposes a CleanKoda implementation task -> tracks test results and reports readiness.
