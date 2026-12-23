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

## Quickstart (Local Development)

Requirements: `uv`, Python 3.12+, Node.js 22+, and Podman (or Docker).

Copy [.env.example](.env.example) to `.env` to configure tokens, LLM provider, and downstream gateway URLs.

### Option A: Podman Compose / GNOME Pods (Recommended)

`compose.yaml` runs `koda` (stateless API/SSE bridge + Web-UI), `koda-worker`, `koda-observer`, and `koda-valkey` as separate containers sharing a single image (`localhost/koda:dev`) with `./src`, `./data`, and `./web/dist` bind-mounted (`:z` for Fedora SELinux).

```bash
# 1. Build Web-UI SPA once (served directly by koda-api)
npm install --prefix web
npm run build --prefix web

# 2. Build image and start Valkey + API + Worker + Observer
podman compose up -d --build

# Optional: also start Slack Socket Mode container (requires KODA_SLACK_* in .env)
podman compose --profile slack up -d
```

- After Python code changes under `src/`, simply click **Restart** in **GNOME Pods** (or run `podman compose restart koda koda-worker koda-observer`) — no image rebuild required.
- Rebuild (`podman compose build`) only when `pyproject.toml` or `uv.lock` changes.

### Option B: Run Services Directly in Terminals

```bash
# 1. Start only Valkey/Redis broker
podman compose up -d valkey

# 2. Install Python dependencies and run offline verification suite
uv sync --all-extras
uv run pytest

# 3. Build Web-UI SPA (served directly by koda-api)
npm install --prefix web
npm run build --prefix web

# 4. Run decoupled Koda services (separate terminals)
uv run koda api
uv run koda worker
uv run koda observer
# Optional: uv run koda slack (requires KODA_SLACK_* env vars)
```

## Status

**Phase 1 scaffold implemented & verified offline** (Stateless `koda-api` + Redis Streams + `koda-worker` + `koda-observer` + `koda-slack` + React/Vite Web-UI + offline security & resumable-SSE tests). Next milestone: verify live `cleankoda --serve` and `flowkoda` endpoint contracts and wire real LLM & Slack integration.
