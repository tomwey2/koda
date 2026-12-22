# Koda

Personal AI **Control Plane, Assistant, and Watchdog** for observing, evaluating, and orchestrating **CleanKoda** (coding agent) and **FlowKoda** (business-workflow engine).

## Architecture Pattern (`02 · Redis Streams + SSE`)

Koda completes the three-agent architecture triad:
- **CleanKoda** — *Control Plane + MicroVM Sandbox* (isolated coding & test execution)
- **FlowKoda** — *Durable Execution (Restate + Saga)* (crash-resilient business workflows & HITL)
- **Koda** — ***Redis Streams + SSE*** (stateless multi-channel API/SSE bridge + async worker pool + deterministic observer + persistent System of Record)

### Core Capabilities

- **Unified Personal Cockpit:** Interact with Koda via **Slack (Socket Mode)** and a built-in **Web-UI** backed by a stateless FastAPI API + Resumable SSE bridge (`Last-Event-ID` mapped 1:1 to Redis Stream IDs).
- **Decoupled Asynchronous Execution:** Chat turns, briefings, and approved proposal executions run in an independent consumer-group worker (`koda-worker`) with `TokenBatcher`, cooperative cancellation, `XLEN` backpressure, and `XAUTOCLAIM` + DLQ recovery.
- **Event-Driven & Deterministic Monitoring:** `koda-observer` connects to CleanKoda's HTTP + Resumable SSE Gateway (`cleankoda --serve`) and monitors FlowKoda workflows, pending HITL approvals, saga rollbacks, and audit-chain integrity using pure Python rules — waking the LLM only when needed.
- **Human-in-the-Loop by Design:** Koda operates in **Observe -> Evaluate -> Propose** mode. Mutating actions on CleanKoda or FlowKoda are emitted as typed **Action Proposals** requiring explicit owner approval in Slack or the Web-UI.
- **Provider-Agnostic LLMs:** Configurable model routing across Anthropic, Gemini, OpenAI, and local models with hard budget guardrails.

## Stack

- **Backend:** Python 3.12+ (`uv`, FastAPI, Redis/Valkey Streams via `redis.asyncio`, async SQLite/PostgreSQL, `slack-bolt` Socket Mode, `httpx` + Resumable SSE)
- **Web-UI:** React + Vite + TypeScript SPA (`fetch`-based Resumable SSE) served by `koda-api`

## Documentation

- [docs/architecture.md](docs/architecture.md) — System architecture (`02 · Redis Streams + SSE`), trust boundaries, security model, and phased roadmap
- [docs/interfaces.md](docs/interfaces.md) — Redis Streams topology, stateless API/SSE spec, connector contracts, proposal schema, and observer rules
- [AGENTS.md](AGENTS.md) — Engineering invariants, security rules, and testing standards

## Status

Currently in **Phase 0 (Architecture & Contracts)**. Next milestone: verify exact `cleankoda --serve` and `flowkoda` contracts and scaffold **Phase 1 (Stateless API + Redis Streams + Worker/Observer + Read-Only Cockpit)**.
