"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { Fragment, memo, useCallback, useEffect, useRef, useState } from "react";
import "./logs.css";

const nf = new Intl.NumberFormat("en-US");
const PRESETS = [
  ["15m", "Last 15 minutes"], ["1h", "Last hour"], ["24h", "Last 24 hours"],
  ["7d", "Last 7 days"], ["30d", "Last 30 days"], ["custom", "Custom range"], ["all", "All stored logs"],
];
const STATUSES = [
  ["all", "All statuses"], ["2xx", "2xx success"], ["3xx", "3xx redirect"],
  ["4xx", "4xx client error"], ["5xx", "5xx server error"],
  ["200", "200 OK"], ["201", "201 Created"], ["204", "204 No Content"],
  ["301", "301 Moved"], ["400", "400 Bad Request"], ["401", "401 Unauthorized"],
  ["429", "429 Too Many Requests"], ["500", "500 Server Error"],
  ["503", "503 Unavailable"], ["504", "504 Gateway Timeout"],
];
const ISSUES = [
  ["all", "All requests"], ["error", "Errors (4xx/5xx)"], ["slow", "High latency"],
  ["duplicate", "Possible duplicates"], ["normal", "Normal only"],
];

const fmtNumber = (v) => v == null ? "—" : nf.format(v);
function fmtTime(ts) {
  return new Date(Number(ts)).toLocaleString("en-GB", {
    hour12: false, timeZone: "UTC", month: "short", day: "2-digit",
    hour: "2-digit", minute: "2-digit", second: "2-digit",
  });
}
function shortId(v) {
  const s = String(v ?? "");
  return s.length > 14 ? `${s.slice(0, 10)}…` : s;
}
function chipClass(code) {
  if (code == null) return "chip";
  if (code >= 500) return "chip chip-err";
  if (code >= 400) return "chip chip-warn";
  if (code >= 300) return "chip";
  return "chip chip-ok";
}
function toLocalInput(ts) {
  const d = new Date(Number(ts));
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

const INITIAL = {
  preset: "1h", from: "", to: "", status: "all", issue: "all", slow: "5000",
  tenant: "", model: "", endpoint: "", requestId: "", q: "", limit: "25",
};

const LiveFeed = memo(function LiveFeed() {
  const [items, setItems] = useState([]);
  const [seen, setSeen] = useState(0);
  useEffect(() => {
    let mounted = true;
    let timer = null;
    const load = async () => {
      const r = await fetch("/api/logs?preset=15m&limit=5", { cache: "no-store" });
      if (!r.ok) return;
      const d = await r.json();
      if (mounted) setItems(d.logs || []);
    };
    load();
    const source = new EventSource("/api/dashboard/stream");
    source.addEventListener("problems", () => {
      if (timer) clearTimeout(timer);
      timer = setTimeout(() => {
        load();
        setSeen((n) => n + 1);
      }, 1000);
    });
    return () => {
      mounted = false;
      source.close();
      if (timer) clearTimeout(timer);
    };
  }, []);
  return (
    <section className="panel" aria-labelledby="live-logs-title">
      <div className="dash-panel-head">
        <h2 id="live-logs-title">Live problematic activity</h2>
        <span className="live-dot" data-state="ready">SSE · {seen} new events</span>
      </div>
      <p className="panel-sub">New records arrive through the existing MongoDB change-stream feed. This list never changes your historical search.</p>
      {items.length === 0 ? (
        <p className="empty-note">Waiting for the next problematic event.</p>
      ) : (
        <ul className="live-log-list">
          {items.map((r) => (
            <li key={r._id}>
              <span className="mono">{fmtTime(r.timestamp)}</span>
              <span className={chipClass(r.statusCode)}>{r.statusCode ?? "—"}</span>
              <span className="mono">{r.model}</span>
              <span className="mono">{shortId(r.requestId)}</span>
              <span className="table-sub">{(r.kinds || []).join(", ")}</span>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
});

// Isolated scroll control for the long historical-results page.
function BackToTop() {
  const [visible, setVisible] = useState(false);
  useEffect(() => {
    const update = () => setVisible(window.scrollY > 600);
    update();
    window.addEventListener("scroll", update, { passive: true });
    return () => window.removeEventListener("scroll", update);
  }, []);
  if (!visible) return null;
  return (
    <button
      type="button"
      className="btn back-to-top"
      aria-label="Back to top"
      onClick={() => {
        document.getElementById("main-content")?.focus({ preventScroll: true });
        window.scrollTo({ top: 0, behavior: "instant" });
      }}
    >
      ↑ Top
    </button>
  );
}

export default function LogsExplorerClient({ email }) {
  const router = useRouter();
  const [form, setForm] = useState(INITIAL);
  const [result, setResult] = useState(null);
  const [cursor, setCursor] = useState(null);
  const [dir, setDir] = useState("older");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(null);
  const [expanded, setExpanded] = useState(null);
  const ready = useRef(false);
  const querySeq = useRef(0);

  useEffect(() => {
    const p = new URLSearchParams(window.location.search);
    const next = { ...INITIAL };
    for (const key of Object.keys(INITIAL)) if (p.has(key)) next[key] = p.get(key);
    setForm(next);
    ready.current = true;
    run(next);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const setField = (key, value) => setForm((f) => ({ ...f, [key]: value }));

  const run = useCallback(async (override) => {
    const ticket = ++querySeq.current;
    setLoading(true);
    setError(null);
    try {
      const source = override || form;
      const p = new URLSearchParams();
      for (const [key, value] of Object.entries(source)) {
        if (value && value !== "all") p.set(key, value);
      }
      if (source.preset === "custom") {
        if (source.from) p.set("from", String(new Date(source.from).getTime()));
        if (source.to) p.set("to", String(new Date(source.to).getTime()));
      }
      p.delete("cursor");
      p.delete("dir");
      const r = await fetch(`/api/logs?${p.toString()}`, { cache: "no-store" });
      if (r.status === 401) { router.push("/login"); return; }
      if (!r.ok) throw new Error(`bad response ${r.status}`);
      const data = await r.json();
      if (ticket !== querySeq.current) return;
      setResult(data);
      setCursor(null);
      setDir("older");
      setExpanded(null);
      window.history.replaceState(null, "", `/logs?${p.toString()}`);
    } catch {
      setError("Could not load logs. Check your filters and try again.");
    } finally {
      setLoading(false);
    }
  }, [form, router]);

  const page = useCallback(async (nextCursor, direction) => {
    if (!nextCursor) return;
    const ticket = ++querySeq.current;
    setLoading(true);
    try {
      const p = new URLSearchParams(window.location.search);
      p.set("cursor", nextCursor);
      p.set("dir", direction);
      const r = await fetch(`/api/logs?${p.toString()}`, { cache: "no-store" });
      if (!r.ok) throw new Error("bad response");
      const data = await r.json();
      if (ticket !== querySeq.current) return;
      setResult(data);
      setCursor(nextCursor);
      setDir(direction);
      setExpanded(null);
      const url = new URLSearchParams(window.location.search);
      url.set("cursor", nextCursor);
      url.set("dir", direction);
      window.history.replaceState(null, "", `/logs?${url.toString()}`);
    } catch {
      setError("Could not load the next page.");
    } finally {
      setLoading(false);
    }
  }, []);

  async function logout() {
    try { await fetch("/api/auth/logout", { method: "POST" }); }
    finally { router.push("/login"); router.refresh(); }
  }

  const logs = result?.logs ?? [];
  const canGoOlder = result?.hasMore && dir !== "newer";
  const canGoNewer = dir === "newer" && logs.length > 0;

  return (
    <>
      <header className="site-header">
        <div className="container">
          <Link href="/" className="brand">
            <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
              <polyline points="3 12 8 12 11 5 14 19 17 12 21 12" />
            </svg>
            AI Gateway Observability
          </Link>
          <nav className="main-nav" aria-label="Main">
            <Link href="/dashboard">Dashboard</Link>
            <Link href="/logs" aria-current="page">Logs</Link>
            <span className="mono account-label">{email}</span>
            <button type="button" className="btn" onClick={logout}>Log out</button>
          </nav>
        </div>
      </header>

      <main className="container dash-main" id="main-content" tabIndex={-1}>
        <div className="dash-head">
          <div>
            <h1>Logs Explorer</h1>
            <p className="dash-sub">Historical investigation over every persisted raw request — independent of the live dashboard.</p>
          </div>
        </div>
        <p className="dash-refresh-note">
          {result ? `${fmtNumber(result.returned)} shown · ${fmtNumber(result.estimatedStored)} documents stored · query ${result.tookMs} ms · issue threshold ${fmtNumber(result.slowThresholdMs)} ms` : "Loading log index…"}
        </p>

        <LiveFeed />

        <section className="panel" aria-labelledby="search-title">
          <h2 id="search-title">Historical search</h2>
          <p className="panel-sub">2xx responses (including 201/204) are successes; only 4xx/5xx are errors. Use issue filters for latency and duplicates.</p>
          <div className="log-filters">
            <label>Time range
              <select value={form.preset} onChange={(e) => setField("preset", e.target.value)}>
                {PRESETS.map(([v, l]) => <option key={v} value={v}>{l}</option>)}
              </select>
            </label>
            {form.preset === "custom" && (
              <>
                <label>From <input type="datetime-local" value={form.from} onChange={(e) => setField("from", e.target.value)} /></label>
                <label>To <input type="datetime-local" value={form.to} onChange={(e) => setField("to", e.target.value)} /></label>
              </>
            )}
            <label>Status
              <select value={form.status} onChange={(e) => setField("status", e.target.value)}>
                {STATUSES.map(([v, l]) => <option key={v} value={v}>{l}</option>)}
              </select>
            </label>
            <label>Issue
              <select value={form.issue} onChange={(e) => setField("issue", e.target.value)}>
                {ISSUES.map(([v, l]) => <option key={v} value={v}>{l}</option>)}
              </select>
            </label>
            <label>Slow threshold (ms)
              <input type="number" min="1" value={form.slow} onChange={(e) => setField("slow", e.target.value)} />
            </label>
            <label>Tenant <input value={form.tenant} onChange={(e) => setField("tenant", e.target.value)} placeholder="tenant-acme" /></label>
            <label>Model <input value={form.model} onChange={(e) => setField("model", e.target.value)} placeholder="gpt-4o" /></label>
            <label>Endpoint <input value={form.endpoint} onChange={(e) => setField("endpoint", e.target.value)} placeholder="/v1/messages" /></label>
            <label>Request ID <input value={form.requestId} onChange={(e) => setField("requestId", e.target.value)} placeholder="uuid" /></label>
            <label>Text search <input value={form.q} onChange={(e) => setField("q", e.target.value)} placeholder="endpoint, model, tenant" /></label>
            <label>Page size
              <select value={form.limit} onChange={(e) => setField("limit", e.target.value)}>
                {[25, 50, 100].map((n) => <option key={n} value={n}>{n}</option>)}
              </select>
            </label>
            <button type="button" className="btn btn-primary" disabled={loading} onClick={() => run()}>Search</button>
            <button type="button" className="btn" disabled={loading} onClick={() => { setForm(INITIAL); run(INITIAL); }}>Reset</button>
          </div>
        </section>

        {error && <div className="error-banner" role="alert"><p>{error}</p></div>}

        <section className="panel" aria-labelledby="results-title">
          <div className="dash-panel-head">
            <h2 id="results-title">Results</h2>
            <span className="table-sub">
              {result?.range ? `${fmtTime(result.range.from)} → ${fmtTime(result.range.to)} UTC` : "—"}
            </span>
          </div>
          {logs.length === 0 && !loading ? (
            <p className="empty-note">No records match these filters.</p>
          ) : (
            <>
              <div className="table-wrap" tabIndex={0} role="region" aria-label="Historical log results, scrollable sideways">
                <table className="data table--logs-explorer" aria-labelledby="results-title">
                  <thead>
                    <tr>
                      <th scope="col">Timestamp (UTC)</th>
                      <th scope="col">Request ID</th>
                      <th scope="col">Tenant</th>
                      <th scope="col">Endpoint</th>
                      <th scope="col">Model</th>
                      <th scope="col">HTTP status</th>
                      <th scope="col" className="num">Latency</th>
                      <th scope="col">Issue</th>
                    </tr>
                  </thead>
                  <tbody>
                    {logs.map((r) => {
                      const open = expanded === r._id;
                      const id = `log-explorer-${String(r._id).replace(/[^a-zA-Z0-9_-]/g, "")}`;
                      const slow = r.latencyMs >= result.slowThresholdMs;
                      return (
                        <Fragment key={r._id}>
                          <tr>
                            <td className="time">
                              <button type="button" className="dash-sort" aria-expanded={open} aria-controls={id}
                                aria-label={`${open ? "Hide" : "Show"} details for ${r.requestId}`}
                                onClick={() => setExpanded(open ? null : r._id)}>
                                <span aria-hidden="true">{open ? "−" : "+"} </span>{fmtTime(r.timestamp)}
                              </button>
                            </td>
                            <td className="mono">{shortId(r.requestId)}</td>
                            <td>{r.tenantId ?? "—"}</td>
                            <td className="mono">{r.endpoint ?? "—"}</td>
                            <td className="mono">{r.model ?? "—"}</td>
                            <td><span className={chipClass(r.statusCode)}>{r.statusCode ?? "—"}</span></td>
                            <td className={`num${slow ? " latency-slow" : ""}`}>{r.latencyMs == null ? "—" : `${fmtNumber(r.latencyMs)} ms`}</td>
                            <td>{(r.kinds || []).map((k) => <span key={k} className={`dash-issue issue-${k}`}>{k}</span>)}</td>
                          </tr>
                          {open && (
                            <tr className="dash-log-detail" id={id}>
                              <td colSpan={8}>
                                <dl className="dash-freshness">
                                  <div><dt>Request ID</dt><dd className="mono">{r.requestId}</dd></div>
                                  <div><dt>Timestamp (UTC)</dt><dd>{fmtTime(r.timestamp)}</dd></div>
                                  <div><dt>Tenant</dt><dd>{r.tenantId ?? "—"}</dd></div>
                                  <div><dt>Client ID</dt><dd className="mono">{r.clientId ?? "—"}</dd></div>
                                  <div><dt>Endpoint</dt><dd className="mono">{r.endpoint ?? "—"}</dd></div>
                                  <div><dt>Model</dt><dd className="mono">{r.model ?? "—"}</dd></div>
                                  <div><dt>HTTP status</dt><dd>{r.statusCode ?? "—"}</dd></div>
                                  <div><dt>Latency</dt><dd>{r.latencyMs == null ? "—" : `${fmtNumber(r.latencyMs)} ms`}</dd></div>
                                  <div><dt>Input tokens</dt><dd>{fmtNumber(r.inputTokens)}</dd></div>
                                  <div><dt>Output tokens</dt><dd>{fmtNumber(r.outputTokens)}</dd></div>
                                  <div><dt>Est. cost</dt><dd>{r.estimated_cost_usd == null ? "—" : `$${Number(r.estimated_cost_usd).toFixed(4)}`}</dd></div>
                                  <div><dt>Possible duplicate</dt><dd>{r.is_possible_duplicate ? "yes" : "no"}</dd></div>
                                </dl>
                                <p className="table-sub">No error-message field exists in raw_request_logs; classification uses status, latency and duplicate flag only.</p>
                              </td>
                            </tr>
                          )}
                        </Fragment>
                      );
                    })}
                  </tbody>
                </table>
              </div>
              <div className="dash-controls dash-pagination">
                <button type="button" className="btn" disabled={!canGoNewer || loading}
                  onClick={() => page(result.newerCursor, "newer")}>Newer</button>
                <button type="button" className="btn" disabled={!canGoOlder || loading}
                  onClick={() => page(result.nextCursor, "older")}>Older{result?.hasMore ? " (more available)" : ""}</button>
              </div>
            </>
          )}
        </section>
        <BackToTop />
      </main>
    </>
  );
}
