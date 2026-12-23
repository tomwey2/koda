# FlowKoda Control-Plane Facade Contract (for Koda)

This document specifies the exact HTTP JSON facade that **FlowKoda** should expose (for example via `uv run flowkoda serve --host 127.0.0.1 --port 8788`) so **Koda** (`koda-observer` and `koda-worker`) can observe and proxy owner-approved HITL actions cleanly without scraping CLIs or sharing database internals.

## Binding & Auth

- **Default bind:** `127.0.0.1:8788` (configured in Koda via `KODA_FLOWKODA_BASE_URL`)
- **Authentication:** Optional bearer token `Authorization: Bearer <KODA_FLOWKODA_API_TOKEN>` (required on all routes except `GET /health` when configured)
- **Idempotency:** All mutating `POST` routes MUST honor the `Idempotency-Key` header.
- **Untrusted Data Isolation:** Read endpoints MUST omit raw untrusted external text (such as `customer_message`, `raw_email`, `external_body`, `ticket_body`) by default.

---

## Read Endpoints (`ToolScope.READ`)

### 1. `GET /health`

Checks FlowKoda facade liveness plus Restate and PostgreSQL reachability.

**Response `200 OK`** (or `503 Service Unavailable` when critical dependencies are down):
```json
{
  "status": "ok",
  "restate": "ok",
  "postgres": "ok",
  "plugins": ["RmaClaimWorkflow"],
  "checked_at": "2026-12-22T12:00:00Z"
}
```

### 2. `GET /api/v1/workflows`

Lists registered workflow plugins and recent/active workflow runs (sanitized metadata only).

**Response `200 OK`:**
```json
{
  "plugins": ["RmaClaimWorkflow"],
  "items": [
    {
      "workflow": "RmaClaimWorkflow",
      "key": "RMA-DEMO-HITL-1",
      "stage": "pending_approval",
      "policy_decision": "REQUIRE_APPROVAL",
      "reason_codes": ["HIGH_VALUE_CLAIM"],
      "created_at": "2026-12-22T10:00:00Z",
      "updated_at": "2026-12-22T10:05:00Z"
    }
  ]
}
```

### 3. `GET /api/v1/workflows/{workflow}/{key}`

Returns sanitized state for a single workflow instance.

**Response `200 OK`:**
```json
{
  "workflow": "RmaClaimWorkflow",
  "key": "RMA-DEMO-HITL-1",
  "stage": "pending_approval",
  "policy_decision": "REQUIRE_APPROVAL",
  "reason_codes": ["HIGH_VALUE_CLAIM"],
  "created_at": "2026-12-22T10:00:00Z",
  "updated_at": "2026-12-22T10:05:00Z"
}
```

### 4. `GET /api/v1/approvals/pending`

Lists all workflows currently blocked in HITL `pending_approval`.

**Response `200 OK`:**
```json
{
  "items": [
    {
      "workflow": "RmaClaimWorkflow",
      "key": "RMA-DEMO-HITL-1",
      "stage": "pending_approval",
      "policy_decision": "REQUIRE_APPROVAL",
      "reason_codes": ["HIGH_VALUE_CLAIM"],
      "waiting_since": "2026-12-22T10:05:00Z"
    }
  ]
}
```

### 5. `GET /api/v1/audit/verify`

Runs FlowKoda's hash-chained audit trail verification (same logic as `uv run flowkoda verify-audit`).

**Response `200 OK`:**
```json
{
  "valid": true,
  "entries_checked": 42,
  "last_hash": "sha256:...",
  "error": null,
  "checked_at": "2026-12-22T12:00:00Z"
}
```

### 6. `GET /api/v1/audit/events`

Returns recent sanitized audit events (`?workflow=<name>&key=<key>&limit=50`). Untrusted free-text fields in event payloads are stripped server-side.

### 7. `GET /api/v1/budget`

Returns daily LLM spend against configured EUR cost budgets (and optional per-workflow spend via `?workflow=<name>&key=<key>`).

---

## Scoped Streamable HTTP MCP Endpoints

Hosted on the same `flowkoda serve` Starlette process, backed by the same `FlowKodaControlService` and protected by the same `Authorization: Bearer <token>` middleware (stateless Streamable HTTP JSON-RPC):

| Endpoint | Scope | Exposed MCP Tools | Intended Consumers |
| :--- | :--- | :--- | :--- |
| `POST /mcp/read` | `read` | `list_workflows`, `get_workflow_status`, `list_pending_approvals`, `query_audit_events`, `verify_audit_chain`, `get_budget_usage` | `koda-worker` (`ToolScope.READ`), read-only external agents |
| `POST /mcp/submit` | `submit` | `submit_workflow` | `koda-worker` (translated to `ProposalActionSpec`, never direct LLM tool) |
| `POST /mcp/hitl` | `hitl` | `record_approval` (`destructiveHint=true`, requires `by`) | Owner-authenticated HITL proxies (`koda-worker` `ProposalExecutor`) |
| `POST /mcp` | `read-submit` | All `read` tools + `submit_workflow` (**excludes** `record_approval`) | External AI agents (Claude, Cursor, Antigravity) |

Local stdio transport is also available via `uv run flowkoda mcp --scope read|submit|read-submit|hitl`.

---

## HITL-Gated Write Endpoints (`ToolScope.EXECUTE_APPROVED`)

Called **only** by Koda's `ProposalExecutor` after explicit human owner approval (`PENDING -> APPROVED`).

### 6. `POST /api/v1/workflows/{workflow}/{key}/approve`

Records an authenticated human owner HITL decision (equivalent to `uv run flowkoda approve`).

**Headers:**
- `Idempotency-Key: koda:prop_...`
- `Authorization: Bearer <token>` (if configured)

**Request Body:**
```json
{
  "action": "APPROVED",
  "by": "tom",
  "comment": "Approved by owner via Koda",
  "metadata": {
    "via": "koda",
    "channel": "web_ui"
  }
}
```

**Response `200 OK`:**
```json
{
  "workflow": "RmaClaimWorkflow",
  "key": "RMA-DEMO-HITL-1",
  "action": "APPROVED",
  "recorded": true
}
```

### 7. `POST /api/v1/workflows/{workflow}/run`

Submits a new workflow execution through FlowKoda's normal policy engine and Restate runtime (equivalent to `uv run flowkoda run`).

**Headers:**
- `Idempotency-Key: koda:prop_...`
- `Authorization: Bearer <token>` (if configured)

**Request Body:**
```json
{
  "key": "RMA-DEMO-2026-001",
  "payload": {
    "claim_id": "RMA-DEMO-2026-001",
    "claim_date": "2026-12-22"
  },
  "submitted_by": "tom",
  "metadata": {
    "via": "koda",
    "channel": "web_ui"
  }
}
```

**Response `202 Accepted` (or `200 OK`):**
```json
{
  "workflow": "RmaClaimWorkflow",
  "key": "RMA-DEMO-2026-001",
  "status": "submitted"
}
```
