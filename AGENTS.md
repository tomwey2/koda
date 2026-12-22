# AGENTS.md — Koda Engineering Guidelines

This file defines non-negotiable architectural invariants, security rules, and engineering standards for human and AI contributors working in the `koda` repository.

Read [docs/architecture.md](docs/architecture.md) and [docs/interfaces.md](docs/interfaces.md) before implementing changes.

---

## 1. Non-Negotiable Architecture Invariants

1. **Preserve the Golden Boundary:**
   - Koda is a **Control Plane, Assistant, and Watchdog** — never a business workflow runtime and never a code-execution sandbox.
   - Do **not** embed business-process logic (belongs in `FlowKoda`) or direct repository code editing/execution (belongs in `CleanKoda`) inside Koda.
2. **Follow `02 · Redis Streams + SSE` Separation:**
   - Keep `koda-api` **completely stateless** (zero in-memory active run state or background LLM execution inside request handlers).
   - All multi-step LLM runs, enrichments, and approved proposal executions MUST be enqueued onto `koda:commands` (`202 Accepted`) and executed by `koda-worker` via Redis consumer groups (`XREADGROUP`/`XACK`/`XAUTOCLAIM`/DLQ).
   - Map SSE `id:` frames 1:1 to Redis Stream IDs (`<ms>-<seq>`), validate `Last-Event-ID`, micro-batch LLM tokens via `TokenBatcher`, emit `: keepalive`, set `X-Accel-Buffering: no`, and always emit a terminal event (`run.completed` / `run.failed` / `run.cancelled`) on per-run streams.
   - Persist durable state (sessions, runs, checkpoints, proposals, stream cursors, findings, audit log) in the relational System of Record so clients can always fall back after Redis stream TTLs expire.
3. **Observe -> Evaluate -> Propose (HITL First):**
   - Koda MUST NOT execute mutating operations on `CleanKoda` or `FlowKoda` autonomously.
   - Any LLM-facing tool registry MUST only expose `ToolScope.READ` tools and `create_action_proposal`.
   - Downstream mutating connector methods (`execute_approved_proposal`) may ONLY be called by `ProposalExecutor` in `koda-worker` after a verified owner approval transition (`PENDING -> APPROVED`).
4. **Deterministic Observer, Not an LLM Polling Loop:**
   - Monitoring rules and alert triggers in `koda-observer` MUST be deterministic Python functions operating on CleanKoda SSE events or FlowKoda snapshots.
   - LLMs are invoked only on-demand (owner chat) or via bounded `koda:commands` enrichment/briefing jobs after a deterministic rule triggers, always under explicit token/cost budgets.
5. **Channel-Agnostic Core:**
   - Slack (`koda-slack`) and the Web-UI MUST both communicate through the same Koda Core services, Redis Streams, and System of Record. Never put business logic, proposal state transitions, or direct downstream connector calls inside Slack handlers or frontend code.
6. **Resumable Streams & Graceful Degradation:**
   - The CleanKoda connector MUST persist its SSE `Last-Event-ID` cursor in the System of Record and reconnect with backoff.
   - If CleanKoda, FlowKoda, Slack, or the LLM provider is unreachable, Koda Core MUST remain healthy in degraded mode and surface explicit connector health status.

---

## 2. Security & Compliance Rules

1. **Single-Owner Access Control:**
   - Enforce owner authentication on all Web-UI/API routes (except `/api/v1/health`), including every SSE stream (`GET /api/v1/events`, `GET /api/v1/runs/{run_id}/events`) and cancel/approval endpoint.
   - Enforce `KODA_SLACK_OWNER_USER_ID` allowlist on all Slack events, commands, and interactive button callbacks before processing.
2. **Cross-Agent Prompt Injection Defense:**
   - Treat all external workflow payloads (e.g., customer messages, external tickets, commit messages, test logs) as **untrusted data**.
   - Prefer sanitized operational metadata in FlowKoda read responses; isolate raw external text explicitly when requested.
   - Never allow observer runs to execute mutating actions.
3. **Owner Identity Propagation:**
   - When executing an approved FlowKoda HITL decision, always pass the authenticated human owner identity and `via: koda` audit metadata — never impersonate a human approval autonomously.
4. **Backpressure & No Secrets in Code, Logs, or Streams:**
   - Enforce `XLEN` queue backpressure on `koda:commands` (`429`/`503`).
   - Load all credentials via environment variables (`.env` excluded from git; document variables in `.env.example`).
   - Never write tokens/secrets into Redis Streams, structured logs, or audit entries.

---

## 3. Tech Stack & Coding Standards

### Backend (`src/koda/`)
- **Python 3.12+** managed with `uv`.
- **FastAPI** + async I/O (`redis.asyncio`, `httpx` + `httpx-sse`, `aiosqlite` / async SQLAlchemy, `slack-bolt` AsyncApp).
- **Strict typing:** Type-annotate all public functions, models, and protocols. Use Pydantic v2 models for API payloads, Redis stream envelopes, settings, and proposal schemas.
- **Formatting & Linting:** Run `uv run ruff check .` and `uv run ruff format --check .` before finishing any Python change.
- **Type Checking:** Run configured static type checker (`pyrefly` or `mypy`) cleanly with zero errors.

### Web-UI (`web/`)
- **React + Vite + TypeScript** (strict TypeScript mode).
- Keep the SPA lightweight, responsive, and directly servable by `koda-api` in production builds.
- Use a `fetch`-based SSE client (supporting `Authorization: Bearer` headers and `Last-Event-ID` reconnects) against `/api/v1/events` and `/api/v1/runs/{run_id}/events`, with REST fallback to `/api/v1/runs/{run_id}` and `/api/v1/overview`.

### LLM Abstraction (`src/koda/llm/`)
- Keep Koda provider-agnostic behind a clean internal `LLMClient` protocol (supporting Anthropic, Gemini, OpenAI, and local models via configuration).
- Enforce per-request token limits, tool-call step caps, and daily budget accounting.

---

## 4. Testing Mandate (Offline-First)

1. **Zero live external calls in default tests:** Unit and integration tests MUST run completely offline using an in-memory/fake Redis Streams broker (plus optional Redis container integration tests), mocked CleanKoda HTTP+SSE servers, fake FlowKoda connectors, fake Slack clients, and deterministic mock LLMs.
2. **Mandatory security regression tests:** Any change touching proposals, tool registration, Slack auth, or Web-UI auth MUST include tests verifying:
   - The LLM tool registry contains no direct mutating tools.
   - Unapproved or expired proposals cannot be executed.
   - Double-approval is idempotent and executes at most once (including under `XAUTOCLAIM` worker redelivery).
   - Non-owner Slack users and unauthenticated Web-UI/SSE requests are rejected.
3. **Stream & resumability tests:** Verify:
   - Gapless `Last-Event-ID` replay on `/api/v1/events` and `/api/v1/runs/{run_id}/events` (including opening SSE *after* worker emits events).
   - Cooperative cancellation (`koda:control:run:{id}`), `XLEN` backpressure, and `XAUTOCLAIM` -> `koda:dlq` + terminal `run.failed` emission.
   - CleanKoda SSE reconnects send persisted `Last-Event-ID` and do not duplicate or lose events.

---

## 5. Development Workflow

- Keep contracts in [docs/interfaces.md](docs/interfaces.md) updated whenever API routes, Redis stream keys/envelopes, SSE event types, connector scopes, or proposal schemas change.
- Prefer small, vertical, testable slices aligned with the roadmap in [docs/architecture.md](docs/architecture.md).
- Never assume undocumented endpoints on `cleankoda --serve` or `flowkoda`; verify actual contracts before implementing adapters.
