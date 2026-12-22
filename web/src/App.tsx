import { FormEvent, useCallback, useEffect, useRef, useState } from "react";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";
import { consumeResumableSse } from "./sse";

interface AgentHealth {
  agent_id: string;
  reachable: boolean;
  status: string;
  detail?: string | null;
}

interface AgentSnapshot {
  agent_id: string;
  health: AgentHealth;
  summary: Record<string, unknown>;
  updated_at: string;
}

interface OverviewResponse {
  agents: Record<string, AgentSnapshot>;
  pending_proposals_count: number;
  recent_findings_count: number;
  generated_at: string;
}

interface ProposalRecord {
  id: string;
  status: string;
  source: string;
  target_agent: string;
  action_type: string;
  risk_level: string;
  title: string;
  rationale: string;
  payload: Record<string, unknown>;
  decided_by?: string | null;
  execution_result?: {
    succeeded?: boolean;
    summary?: string;
    error?: string | null;
  } | null;
}

interface FindingRecord {
  id: string;
  rule_id: string;
  source_agent: string;
  severity: string;
  title: string;
  summary?: string | null;
  acknowledged: boolean;
  created_at: string;
}

interface ToolBadge {
  name: string;
  done: boolean;
  ok?: boolean;
}

interface ChatItem {
  id: string;
  role: "user" | "assistant";
  content: string;
  status?: string;
  tools?: ToolBadge[];
}

const DEFAULT_TOKEN_KEY = "koda_owner_token";

export function App() {
  const [token, setToken] = useState<string>(
    () => window.localStorage.getItem(DEFAULT_TOKEN_KEY) ?? "dev-local-owner-token"
  );
  const [cockpitStatus, setCockpitStatus] = useState<string>("disconnected");
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [findings, setFindings] = useState<FindingRecord[]>([]);
  const [proposals, setProposals] = useState<ProposalRecord[]>([]);
  const [recentProposals, setRecentProposals] = useState<ProposalRecord[]>([]);
  const [sessionId, setSessionId] = useState<string | null>(null);
  const [messages, setMessages] = useState<ChatItem[]>([]);
  const [prompt, setPrompt] = useState<string>("");
  const [activeRunId, setActiveRunId] = useState<string | null>(null);
  const [errorBanner, setErrorBanner] = useState<string | null>(null);
  const runAbortRef = useRef<AbortController | null>(null);

  const authHeaders = useCallback(
    () => ({
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
    }),
    [token]
  );

  const refreshState = useCallback(async () => {
    try {
      setErrorBanner(null);
      const [ovRes, findRes, allPropRes] = await Promise.all([
        fetch("/api/v1/overview", { headers: authHeaders() }),
        fetch("/api/v1/findings?acknowledged=false", { headers: authHeaders() }),
        fetch("/api/v1/proposals", { headers: authHeaders() }),
      ]);
      if (!ovRes.ok || !findRes.ok || !allPropRes.ok) {
        throw new Error(
          `Auth or API error (${ovRes.status}/${findRes.status}/${allPropRes.status})`
        );
      }
      setOverview((await ovRes.json()) as OverviewResponse);
      setFindings((await findRes.json()) as FindingRecord[]);
      const allProps = (await allPropRes.json()) as ProposalRecord[];
      setProposals(allProps.filter((p) => p.status === "PENDING"));
      setRecentProposals(allProps.filter((p) => p.status !== "PENDING").slice(0, 5));
    } catch (err) {
      setErrorBanner(err instanceof Error ? err.message : String(err));
    }
  }, [authHeaders]);

  useEffect(() => {
    window.localStorage.setItem(DEFAULT_TOKEN_KEY, token);
    void refreshState();

    const controller = new AbortController();
    void consumeResumableSse({
      url: "/api/v1/events",
      token,
      signal: controller.signal,
      reconnect: true,
      onStatus: (st) => setCockpitStatus(st),
      onError: (err) => setErrorBanner(err.message),
      onFrame: () => {
        void refreshState();
      },
    });
    return () => controller.abort();
  }, [token, refreshState]);

  const ensureSession = async (): Promise<string> => {
    if (sessionId) {
      return sessionId;
    }
    const res = await fetch("/api/v1/sessions", {
      method: "POST",
      headers: authHeaders(),
      body: JSON.stringify({ title: "Cockpit Chat" }),
    });
    if (!res.ok) {
      throw new Error(`Failed to create session (${res.status})`);
    }
    const created = (await res.json()) as { id: string };
    setSessionId(created.id);
    return created.id;
  };

  const streamRunToChat = async (
    accepted: { run_id: string; stream_url: string },
    assistantItemId: string
  ) => {
    setActiveRunId(accepted.run_id);
    const controller = new AbortController();
    runAbortRef.current = controller;

    await consumeResumableSse({
      url: accepted.stream_url,
      token,
      signal: controller.signal,
      reconnect: true,
      onFrame: (frame) => {
        const parsed = JSON.parse(frame.data) as {
          event?: string;
          data?: {
            delta?: string;
            error?: string;
            status?: string;
            tool?: string;
            summary?: { ok?: boolean };
          };
        };
        if (frame.event === "tool.started" && parsed.data?.tool) {
          const toolName = parsed.data.tool;
          setMessages((prev) =>
            prev.map((m) =>
              m.id === assistantItemId
                ? {
                    ...m,
                    status: "RUNNING_TOOL",
                    tools: [...(m.tools ?? []), { name: toolName, done: false }],
                  }
                : m
            )
          );
        } else if (frame.event === "tool.completed" && parsed.data?.tool) {
          const toolName = parsed.data.tool;
          const ok = parsed.data.summary?.ok ?? true;
          setMessages((prev) =>
            prev.map((m) => {
              if (m.id !== assistantItemId) {
                return m;
              }
              const existing = m.tools ?? [];
              const idx = existing.findIndex((t) => t.name === toolName && !t.done);
              const nextTools =
                idx === -1
                  ? [...existing, { name: toolName, done: true, ok }]
                  : existing.map((t, i) => (i === idx ? { ...t, done: true, ok } : t));
              return { ...m, tools: nextTools };
            })
          );
        } else if (frame.event === "proposal.created") {
          void refreshState();
        } else if (frame.event === "llm.delta" && parsed.data?.delta) {
          const delta = parsed.data.delta;
          setMessages((prev) =>
            prev.map((m) =>
              m.id === assistantItemId
                ? { ...m, content: m.content + delta, status: "STREAMING" }
                : m
            )
          );
        } else if (
          frame.event === "run.completed" ||
          frame.event === "run.failed" ||
          frame.event === "run.cancelled"
        ) {
          controller.abort();
          setActiveRunId(null);
          setMessages((prev) =>
            prev.map((m) =>
              m.id === assistantItemId
                ? {
                    ...m,
                    content:
                      m.content ||
                      (parsed.data?.error ? `Error: ${parsed.data.error}` : "(completed)"),
                    status: frame.event,
                  }
                : m
            )
          );
        }
      },
      onError: async (err) => {
        setErrorBanner(`Stream interrupted (${err.message}), checking REST fallback...`);
        const fallbackRes = await fetch(`/api/v1/runs/${accepted.run_id}`, {
          headers: authHeaders(),
        });
        if (fallbackRes.ok) {
          const runData = (await fallbackRes.json()) as {
            status: string;
            output_text?: string | null;
          };
          if (["COMPLETED", "FAILED", "CANCELLED"].includes(runData.status)) {
            controller.abort();
            setActiveRunId(null);
            setMessages((prev) =>
              prev.map((m) =>
                m.id === assistantItemId
                  ? { ...m, content: runData.output_text ?? m.content, status: runData.status }
                  : m
              )
            );
          }
        }
      },
    });
  };

  const handleSend = async (event: FormEvent) => {
    event.preventDefault();
    const trimmed = prompt.trim();
    if (!trimmed || activeRunId) {
      return;
    }
    setPrompt("");
    setErrorBanner(null);

    try {
      const sid = await ensureSession();
      const userItemId = `u_${Date.now()}`;
      const assistantItemId = `a_${Date.now()}`;
      setMessages((prev) => [
        ...prev,
        { id: userItemId, role: "user", content: trimmed },
        { id: assistantItemId, role: "assistant", content: "", status: "QUEUED" },
      ]);

      const postRes = await fetch(`/api/v1/sessions/${sid}/messages`, {
        method: "POST",
        headers: authHeaders(),
        body: JSON.stringify({ content: trimmed }),
      });
      if (!postRes.ok) {
        throw new Error(`Failed to enqueue run (${postRes.status})`);
      }
      const accepted = (await postRes.json()) as { run_id: string; stream_url: string };
      await streamRunToChat(accepted, assistantItemId);
    } catch (err) {
      setActiveRunId(null);
      setErrorBanner(err instanceof Error ? err.message : String(err));
    }
  };

  const handleBriefing = async () => {
    if (activeRunId) {
      return;
    }
    setErrorBanner(null);
    try {
      const sid = await ensureSession();
      const userItemId = `u_${Date.now()}`;
      const assistantItemId = `a_${Date.now()}`;
      setMessages((prev) => [
        ...prev,
        { id: userItemId, role: "user", content: "Generate Control Plane Briefing" },
        { id: assistantItemId, role: "assistant", content: "", status: "QUEUED" },
      ]);
      const postRes = await fetch("/api/v1/briefings", {
        method: "POST",
        headers: authHeaders(),
        body: JSON.stringify({ session_id: sid }),
      });
      if (!postRes.ok) {
        throw new Error(`Failed to enqueue briefing (${postRes.status})`);
      }
      const accepted = (await postRes.json()) as { run_id: string; stream_url: string };
      await streamRunToChat(accepted, assistantItemId);
    } catch (err) {
      setActiveRunId(null);
      setErrorBanner(err instanceof Error ? err.message : String(err));
    }
  };

  const handleAcknowledgeFinding = async (findingId: string) => {
    const res = await fetch(`/api/v1/findings/${findingId}/ack`, {
      method: "POST",
      headers: authHeaders(),
    });
    if (!res.ok) {
      setErrorBanner(`Failed to acknowledge finding (${res.status})`);
      return;
    }
    await refreshState();
  };

  const handleCancelRun = async () => {
    if (!activeRunId) {
      return;
    }
    await fetch(`/api/v1/runs/${activeRunId}/cancel`, {
      method: "POST",
      headers: authHeaders(),
    });
  };

  const handleProposalDecision = async (id: string, action: "approve" | "reject") => {
    const res = await fetch(`/api/v1/proposals/${id}/${action}`, {
      method: "POST",
      headers: authHeaders(),
      body: JSON.stringify({ comment: `${action}d via Web-UI Cockpit` }),
    });
    if (!res.ok) {
      setErrorBanner(`Proposal ${action} failed (${res.status})`);
      return;
    }
    await refreshState();
  };

  return (
    <div className="layout">
      <header className="topbar">
        <div>
          <h1>Koda Control Plane</h1>
          <span className="subtitle">02 · Redis Streams + SSE · Single-Owner Cockpit</span>
        </div>
        <div className="auth-box">
          <span className={`pill pill-${cockpitStatus}`}>SSE: {cockpitStatus}</span>
          <input
            type="password"
            value={token}
            onChange={(e) => setToken(e.target.value)}
            placeholder="Owner Bearer Token"
            aria-label="Owner Bearer Token"
          />
        </div>
      </header>

      {errorBanner && <div className="banner-error">{errorBanner}</div>}

      <main className="grid">
        <section className="panel">
          <h2>Connected Agents</h2>
          <div className="cards">
            {["cleankoda", "flowkoda"].map((agentId) => {
              const snap = overview?.agents[agentId];
              const summary = snap?.summary ?? {};
              const workflows = Array.isArray(summary.workflows) ? summary.workflows : [];
              const pendingApprovals = Array.isArray(summary.pending_approvals)
                ? summary.pending_approvals
                : [];
              const tasks = Array.isArray(summary.tasks) ? summary.tasks : [];
              const auditChain =
                summary.audit_chain && typeof summary.audit_chain === "object"
                  ? (summary.audit_chain as { valid?: boolean; entries_checked?: number })
                  : null;

              return (
                <div key={agentId} className="card">
                  <div className="card-head">
                    <strong>{agentId}</strong>
                    <span className={`pill pill-${snap?.health.status ?? "offline"}`}>
                      {snap?.health.status ?? "awaiting sync"}
                    </span>
                  </div>
                  <p className="muted">{snap?.health.detail ?? "Observer not synced yet"}</p>
                  {snap?.health.reachable && agentId === "flowkoda" && (
                    <div className="metrics">
                      <span className="pill">Workflows: {workflows.length}</span>
                      <span className="pill">Pending Approvals: {pendingApprovals.length}</span>
                      {auditChain && typeof auditChain.valid === "boolean" && (
                        <span className={`pill ${auditChain.valid ? "pill-ok" : "pill-degraded"}`}>
                          Audit: {auditChain.valid ? "valid" : "BROKEN"}
                          {typeof auditChain.entries_checked === "number"
                            ? ` (${auditChain.entries_checked})`
                            : ""}
                        </span>
                      )}
                    </div>
                  )}
                  {snap?.health.reachable && agentId === "cleankoda" && (
                    <div className="metrics">
                      <span className="pill">Tasks: {tasks.length}</span>
                      {typeof summary.pool === "object" && summary.pool !== null && (
                        <span className="pill">
                          Warm Pool:{" "}
                          {String((summary.pool as { warm_ready?: number }).warm_ready ?? 0)} ready
                        </span>
                      )}
                      {typeof summary.policy_denials === "number" && (
                        <span
                          className={`pill ${summary.policy_denials > 0 ? "pill-degraded" : "pill-ok"}`}
                        >
                          Policy Denials: {summary.policy_denials}
                        </span>
                      )}
                    </div>
                  )}
                </div>
              );
            })}
          </div>

          <h2>Watchdog Findings ({findings.length})</h2>
          {findings.length === 0 ? (
            <p className="muted">No active watchdog alerts.</p>
          ) : (
            <div className="proposals">
              {findings.map((finding) => (
                <div key={finding.id} className="card">
                  <div className="card-head">
                    <strong>{finding.title}</strong>
                    <span className={`pill pill-sev-${finding.severity}`}>{finding.severity}</span>
                  </div>
                  <div className="metrics">
                    <span className="pill">{finding.source_agent}</span>
                    <span className="pill">{finding.rule_id}</span>
                  </div>
                  {finding.summary && (
                    <div className="md-content finding-summary">
                      <Markdown remarkPlugins={[remarkGfm]}>{finding.summary}</Markdown>
                    </div>
                  )}
                  <div className="actions">
                    <button
                      type="button"
                      className="btn-secondary"
                      onClick={() => void handleAcknowledgeFinding(finding.id)}
                    >
                      Acknowledge
                    </button>
                  </div>
                </div>
              ))}
            </div>
          )}

          <h2>Action Proposal Inbox ({proposals.length})</h2>
          {proposals.length === 0 ? (
            <p className="muted">No pending proposals. Koda operates in Observe → Propose mode.</p>
          ) : (
            <div className="proposals">
              {proposals.map((prop) => (
                <div key={prop.id} className="card">
                  <div className="card-head">
                    <strong>{prop.title}</strong>
                    <div className="metrics">
                      <span className="pill">{prop.source}</span>
                      <span className="pill">{prop.risk_level}</span>
                    </div>
                  </div>
                  <p className="muted">{prop.rationale}</p>
                  <pre className="code-block">
                    {prop.target_agent} :: {prop.action_type}
                    {"\n"}
                    {JSON.stringify(prop.payload, null, 2)}
                  </pre>
                  <div className="actions">
                    <button
                      type="button"
                      className="btn-approve"
                      onClick={() => void handleProposalDecision(prop.id, "approve")}
                    >
                      Approve
                    </button>
                    <button
                      type="button"
                      className="btn-reject"
                      onClick={() => void handleProposalDecision(prop.id, "reject")}
                    >
                      Reject
                    </button>
                  </div>
                </div>
              ))}
            </div>
          )}

          {recentProposals.length > 0 && (
            <>
              <h2>Recent Proposal Outcomes</h2>
              <div className="proposals">
                {recentProposals.map((prop) => (
                  <div key={prop.id} className="card">
                    <div className="card-head">
                      <strong>{prop.title}</strong>
                      <span
                        className={`pill ${
                          prop.status === "EXECUTED"
                            ? "pill-ok"
                            : prop.status === "FAILED"
                              ? "pill-sev-critical"
                              : ""
                        }`}
                      >
                        {prop.status}
                      </span>
                    </div>
                    {prop.execution_result?.error ? (
                      <p className="error-text">{prop.execution_result.error}</p>
                    ) : prop.execution_result?.summary ? (
                      <p className="muted">{prop.execution_result.summary}</p>
                    ) : null}
                  </div>
                ))}
              </div>
            </>
          )}
        </section>

        <section className="panel chat-panel">
          <div className="card-head" style={{ marginBottom: "0.75rem" }}>
            <h2 style={{ margin: 0 }}>Assistant Console</h2>
            <button
              type="button"
              className="btn-secondary"
              disabled={Boolean(activeRunId)}
              onClick={() => void handleBriefing()}
            >
              Briefing
            </button>
          </div>
          <div className="chat-log">
            {messages.length === 0 && (
              <p className="muted">
                Ask Koda about CleanKoda coding tasks or FlowKoda pending approvals.
              </p>
            )}
            {messages.map((m) => (
              <div key={m.id} className={`msg msg-${m.role}`}>
                <div className="msg-role">
                  {m.role === "user" ? "Owner" : "Koda"}
                  {m.status && <span className="msg-status">{m.status}</span>}
                </div>
                {m.tools && m.tools.length > 0 && (
                  <div className="tool-badges">
                    {m.tools.map((t, idx) => (
                      <span
                        key={`${t.name}-${idx}`}
                        className={`pill ${
                          !t.done ? "pill-connecting" : t.ok ? "pill-ok" : "pill-degraded"
                        }`}
                      >
                        {!t.done ? "⏳" : t.ok ? "✓" : "⚠"} {t.name}
                      </span>
                    ))}
                  </div>
                )}
                {m.role === "assistant" ? (
                  <div className="md-content">
                    <Markdown remarkPlugins={[remarkGfm]}>{m.content}</Markdown>
                  </div>
                ) : (
                  <div className="msg-text">{m.content}</div>
                )}
              </div>
            ))}
          </div>

          <form className="chat-form" onSubmit={(e) => void handleSend(e)}>
            <input
              type="text"
              value={prompt}
              onChange={(e) => setPrompt(e.target.value)}
              placeholder="Ask Koda (e.g., Check FlowKoda pending approvals)..."
              disabled={Boolean(activeRunId)}
            />
            {activeRunId ? (
              <button type="button" className="btn-reject" onClick={() => void handleCancelRun()}>
                Cancel
              </button>
            ) : (
              <button type="submit" className="btn-approve">
                Send
              </button>
            )}
          </form>
        </section>
      </main>
    </div>
  );
}
