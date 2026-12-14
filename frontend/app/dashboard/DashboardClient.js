"use client";

import { Fragment, useCallback, useEffect, useRef, useState } from "react";
import Link from "next/link";
import { useRouter } from "next/navigation";
import "./dashboard.css";

const nf = new Intl.NumberFormat("en-US");
const metrics = { requests: "Requests", errors: "Errors", cost: "Est. cost" };
const SORT_KEYS = {
  requests: "Requests",
  tokens: "Tokens",
  cost: "Est. cost",
  errors: "Errors",
  errorRate: "Error rate",
  avgLatency: "Avg latency (ms)",
};
// Spark emits one window per minute. A newest signal older than this is
// presented as stale instead of implying the pipeline is current.
const STALE_AFTER_MS = 3 * 60_000;
const REFRESH_SECONDS = 30;

const fmtNumber = (value) => value == null ? "—" : nf.format(value);

function fmtCost(v, digits = 2) {
  if (v == null) return "—";
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  }).format(v || 0);
}

const fmtMetric = (metric, value) => metric === "cost" ? fmtCost(value, 2) : fmtNumber(value);
const fmtRate = (value) => value == null ? "—" : `${(value * 100).toFixed(1)}%`;
const fmtMs = (value) => value == null ? "—" : nf.format(Math.round(value));
const fmtAxis = (metric, value) => metric === "cost" ? fmtCost(value, 0) : fmtNumber(value);

function fmtTime(ts) {
  return new Date(ts).toLocaleString("en-GB", {
    hour12: false,
    timeZone: "UTC",
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function fmtClock(ts) {
  return new Date(ts).toLocaleString("en-GB", {
    hour12: false,
    timeZone: "UTC",
    hour: "2-digit",
    minute: "2-digit",
  });
}

// API timestamps arrive as ISO strings (windows) or epoch-ms numbers (logs).
function toMs(value) {
  if (value == null) return null;
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (value instanceof Date) return value.getTime();
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function fmtAge(ts, nowMs) {
  const t = toMs(ts);
  if (t == null) return "—";
  const diff = Math.max(0, nowMs - t);
  const seconds = Math.round(diff / 1000);
  if (seconds < 5) return "just now";
  if (seconds < 60) return `${seconds}s ago`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.floor(minutes / 60);
  const rest = minutes % 60;
  if (hours < 48) return rest ? `${hours}h ${rest}m ago` : `${hours}h ago`;
  return `${Math.floor(hours / 24)}d ago`;
}

function chipClass(status) {
  if (status < 300) return "chip chip-ok";
  if (status < 500) return "chip chip-warn";
  return "chip chip-err";
}

function shortId(id) {
  const text = String(id ?? "");
  return text.length > 12 ? `${text.slice(0, 8)}…` : text;
}

export default function DashboardClient({ email }) {
  const router = useRouter();
  const [data, setData] = useState(null);
  const [error, setError] = useState(null);
  const [refreshing, setRefreshing] = useState(false);
  const pending = useRef(false);
  const [fetchedAt, setFetchedAt] = useState(null);
  const [now, setNow] = useState(() => Date.now());
  const [paused, setPaused] = useState(false);
  const pausedRef = useRef(false);
  const lastLoadRef = useRef(Date.now());
  const [metric, setMetric] = useState("requests");
  const [modelSortKey, setModelSortKey] = useState("requests");
  const [modelSortDir, setModelSortDir] = useState("desc");
  const [tenantSortKey, setTenantSortKey] = useState("requests");
  const [tenantSortDir, setTenantSortDir] = useState("desc");
  const [errorsOnly, setErrorsOnly] = useState(false);
  const [expandedLog, setExpandedLog] = useState(null);
  const [endpointSelection, setEndpointSelection] = useState({});
  const [selectedPoint, setSelectedPoint] = useState(null);
  const [showChartTable, setShowChartTable] = useState(false);
  const urlReady = useRef(false);

  const load = useCallback(async () => {
    if (pending.current) return;
    pending.current = true;
    setRefreshing(true);
    try {
      const res = await fetch("/api/dashboard", { cache: "no-store" });
      if (res.status === 401) {
        router.push("/login");
        return;
      }
      if (!res.ok) throw new Error(`bad response ${res.status}`);
      const json = await res.json();
      setData(json);
      setFetchedAt(new Date());
      setError(null);
    } catch {
      setError("Couldn't load dashboard data. Check your connection and try again.");
    } finally {
      pending.current = false;
      setRefreshing(false);
      lastLoadRef.current = Date.now();
    }
  }, [router]);

  // Initial load + guarded polling: skip while paused or the tab is hidden,
  // and refresh immediately when the presenter returns to the tab.
  useEffect(() => {
    load();
    const t = setInterval(() => {
      if (!pausedRef.current && !document.hidden) load();
    }, REFRESH_SECONDS * 1000);
    const onVisible = () => {
      if (!document.hidden && !pausedRef.current) {
        lastLoadRef.current = Date.now();
        load();
      }
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      clearInterval(t);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [load]);

  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, []);

  // Restore view state from the URL once, then keep it shareable.
  useEffect(() => {
    const params = new URLSearchParams(window.location.search);
    if (metrics[params.get("metric")]) setMetric(params.get("metric"));
    if (SORT_KEYS[params.get("sort")]) setModelSortKey(params.get("sort"));
    if (params.get("dir") === "asc" || params.get("dir") === "desc") setModelSortDir(params.get("dir"));
    if (SORT_KEYS[params.get("tsort")]) setTenantSortKey(params.get("tsort"));
    if (params.get("tdir") === "asc" || params.get("tdir") === "desc") setTenantSortDir(params.get("tdir"));
    if (params.get("errors") === "1") setErrorsOnly(true);
    const t = params.get("tenant");
    const m = params.get("model");
    if (t || m) setEndpointSelection({ tenant: t ?? undefined, model: m ?? undefined });
    urlReady.current = true;
  }, []);

  useEffect(() => {
    if (!urlReady.current) return;
    const params = new URLSearchParams();
    if (metric !== "requests") params.set("metric", metric);
    if (modelSortKey !== "requests" || modelSortDir !== "desc") {
      params.set("sort", modelSortKey);
      params.set("dir", modelSortDir);
    }
    if (tenantSortKey !== "requests" || tenantSortDir !== "desc") {
      params.set("tsort", tenantSortKey);
      params.set("tdir", tenantSortDir);
    }
    if (errorsOnly) params.set("errors", "1");
    if (endpointSelection.tenant) params.set("tenant", endpointSelection.tenant);
    if (endpointSelection.model) params.set("model", endpointSelection.model);
    const query = params.toString();
    window.history.replaceState(null, "", query ? `?${query}` : window.location.pathname);
  }, [metric, modelSortKey, modelSortDir, tenantSortKey, tenantSortDir, errorsOnly, endpointSelection]);

  function togglePaused() {
    const next = !paused;
    setPaused(next);
    pausedRef.current = next;
    if (!next) {
      lastLoadRef.current = Date.now();
      load();
    }
  }

  async function logout() {
    try {
      await fetch("/api/auth/logout", { method: "POST" });
    } finally {
      router.push("/login");
      router.refresh();
    }
  }

  const series = data?.series ?? [];
  const measuredPoints = series
    .map((point, index) => ({ ...point, index }))
    .filter((point) => point[metric] != null);
  const peak = measuredPoints.reduce(
    (best, point) => (!best || point[metric] > best[metric] ? point : best),
    null,
  );
  const ceiling = peak?.[metric] || (metric === "cost" ? 0.01 : 1);
  const rangeStartMs = toMs(data?.range?.start);
  const firstMeasuredAt = rangeStartMs != null && measuredPoints.length
    ? rangeStartMs + measuredPoints[0].index * 60_000
    : null;
  const selectedIndex = selectedPoint != null && series[selectedPoint]
    ? selectedPoint
    : (peak?.index ?? measuredPoints[measuredPoints.length - 1]?.index ?? 0);
  const selectedValue = series[selectedIndex]?.[metric];

  const direction = modelSortDir === "desc" ? -1 : 1;
  const models = [...(data?.models ?? [])].sort((a, b) =>
    direction * ((a[modelSortKey] ?? -1) - (b[modelSortKey] ?? -1)) || a.model.localeCompare(b.model));
  const tenantDirection = tenantSortDir === "desc" ? -1 : 1;
  const tenantRows = [...(data?.tenants ?? [])].sort((a, b) =>
    tenantDirection * ((a[tenantSortKey] ?? -1) - (b[tenantSortKey] ?? -1)) || a.tenant.localeCompare(b.tenant));
  const logs = (data?.recentLogs ?? []).filter((row) => !errorsOnly || row.statusCode >= 400);
  const endpointWindows = data?.endpointWindows ?? [];
  const tenants = [...new Set(endpointWindows.map((row) => row.tenant))];
  const tenant = tenants.includes(endpointSelection.tenant) ? endpointSelection.tenant : tenants[0];
  const tenantWindows = endpointWindows.filter((row) => row.tenant === tenant);
  const ranking = tenantWindows.find((row) => row.model === endpointSelection.model) ?? tenantWindows[0];
  const routingRows = endpointWindows
    .map((row) => ({ ...row, top: row.endpoints?.[0] ?? null }))
    .filter((row) => row.top);

  // Pipeline freshness is derived from stored data, never from fetch success.
  const latestEnd = data?.latestWindow?.end ?? data?.latestWindow?.start ?? null;
  const lastLogAt = (data?.recentLogs ?? []).reduce((latest, row) => {
    const t = toMs(row.timestamp);
    return t != null && (latest == null || t > latest) ? t : latest;
  }, null);
  const signalMs = [toMs(latestEnd), lastLogAt]
    .filter((value) => value != null)
    .reduce((latest, value) => (latest == null || value > latest ? value : latest), null);
  const signalAge = signalMs != null ? now - signalMs : null;
  const pipelineState = !data
    ? (error ? "unavailable" : "loading")
    : error
      ? "unavailable"
      : signalMs == null
        ? "nodata"
        : signalAge <= STALE_AFTER_MS
          ? "live"
          : "stale";

  const statusText = pipelineState === "loading"
    ? "Loading…"
    : pipelineState === "unavailable"
      ? (data ? "Showing last available data" : "Data unavailable")
      : pipelineState === "nodata"
        ? "No pipeline data yet"
        : pipelineState === "stale"
          ? `Stale · last window ${fmtAge(latestEnd, now)}`
          : `Live · last event ${fmtAge(signalMs, now)}`;
  const statusKind = pipelineState === "live"
    ? "ready"
    : pipelineState === "stale"
      ? "stale"
      : pipelineState === "unavailable"
        ? "error"
        : "pending";
  // Routine polling must not chatter: only stale / empty transitions announce.
  const liveAnnouncement = pipelineState === "stale"
    ? `Pipeline looks delayed. Latest processed minute ended ${fmtAge(latestEnd, now)}.`
    : pipelineState === "nodata"
      ? "No pipeline data has been stored yet."
      : "";

  const countdown = paused
    ? null
    : Math.max(0, REFRESH_SECONDS - Math.floor((now - lastLoadRef.current) / 1000));

  function pickSort(key) {
    if (key === modelSortKey) {
      setModelSortDir((dir) => (dir === "desc" ? "asc" : "desc"));
    } else {
      setModelSortKey(key);
      setModelSortDir("desc");
    }
  }

  function pickTenantSort(key) {
    if (key === tenantSortKey) {
      setTenantSortDir((dir) => (dir === "desc" ? "asc" : "desc"));
    } else {
      setTenantSortKey(key);
      setTenantSortDir("desc");
    }
  }

  function focusPoint(index) {
    document.querySelector(`[data-chart-index="${index}"]`)?.focus();
  }

  function onChartKeyDown(event, index) {
    let next = null;
    if (event.key === "ArrowRight") next = Math.min(series.length - 1, index + 1);
    else if (event.key === "ArrowLeft") next = Math.max(0, index - 1);
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = series.length - 1;
    if (next == null) return;
    event.preventDefault();
    setSelectedPoint(next);
    focusPoint(next);
  }

  const errorRate = data?.totals?.errorRate;
  const errorRateNote = errorRate == null
    ? "4xx + 5xx share"
    : errorRate >= 0.1
      ? "High · 4xx + 5xx share (alerts at ≥10%)"
      : errorRate >= 0.05
        ? "Elevated · 4xx + 5xx share (alerts at ≥10%)"
        : "4xx + 5xx share";

  return (
    <>
      <header className="site-header">
        <div className="container">
          <Link href="/" className="brand">
            <svg
              width="22"
              height="22"
              viewBox="0 0 24 24"
              fill="none"
              stroke="currentColor"
              strokeWidth="2"
              strokeLinecap="round"
              strokeLinejoin="round"
              aria-hidden="true"
            >
              <polyline points="3 12 8 12 11 5 14 19 17 12 21 12" />
            </svg>
            AI Gateway Observability
          </Link>
          <nav className="main-nav" aria-label="Main">
            <Link href="/" style={{ alignSelf: "center" }}>
              Overview
            </Link>
            <Link href="/dashboard" aria-current="page" style={{ alignSelf: "center" }}>
              Dashboard
            </Link>
            <span className="mono account-label">
              {email}
            </span>
            <button type="button" className="btn" onClick={logout}>
              Log out
            </button>
          </nav>
        </div>
      </header>

      <main className="container dash-main" id="main-content" tabIndex={-1}>
        <div className="dash-head">
          <div>
            <h1>Dashboard</h1>
            <p className="dash-sub">
              Live gateway traffic from MongoDB Atlas · The pipeline status below describes stored data, not this page load.
            </p>
          </div>
          <div className="dash-actions">
            <span className="live-dot" data-state={statusKind}>{statusText}</span>
            <span className="sr-only" role="status">{liveAnnouncement}</span>
            <button
              type="button"
              className="btn"
              aria-pressed={paused}
              onClick={togglePaused}
            >
              {paused ? "Resume updates" : "Pause updates"}
            </button>
            <button
              type="button"
              className="btn"
              disabled={refreshing}
              onClick={load}
            >
              {refreshing ? "Refreshing…" : error ? "Retry refresh" : "Refresh now"}
            </button>
          </div>
        </div>
        <p className="dash-refresh-note">
          {paused
            ? "Auto-refresh is paused — the view will not update until you resume."
            : `Auto-refresh every ${REFRESH_SECONDS} seconds${countdown != null ? ` · next update in ${countdown}s` : ""}.`}
        </p>

        <dl className="dash-freshness" aria-label="Data freshness">
          <div>
            <dt>Chart range</dt>
            <dd>
              Last 60 minutes · {measuredPoints.length} of 60 minutes have data
              {firstMeasuredAt != null ? ` since ${fmtClock(firstMeasuredAt)} UTC` : ""}
            </dd>
          </div>
          <div>
            <dt>Latest processed minute</dt>
            <dd>
              {latestEnd
                ? `Ended ${fmtAge(latestEnd, now)} · ${fmtTime(latestEnd)} UTC`
                : "No processed minutes stored yet"}
            </dd>
          </div>
          <div>
            <dt>Last request event</dt>
            <dd>
              {lastLogAt != null
                ? `${fmtAge(lastLogAt, now)} · ${fmtTime(lastLogAt)} UTC`
                : "—"}
            </dd>
          </div>
          <div>
            <dt>Last checked</dt>
            <dd>{fetchedAt ? `${fmtTime(fetchedAt)} UTC` : "—"}</dd>
          </div>
        </dl>

        {pipelineState === "stale" && (
          <div className="stale-banner" role="status">
            <p>
              The pipeline looks delayed — the latest processed minute ended{" "}
              {fmtAge(latestEnd, now)}. Numbers below may be out of date.
            </p>
          </div>
        )}

        {error && (
          <div className="error-banner" role="alert">
            <p>
              {error}
              {data && ` Showing values from the last successful check${fetchedAt ? ` at ${fmtTime(fetchedAt)} UTC` : ""}.`}
            </p>
            <button type="button" className="btn" onClick={load} disabled={refreshing}>
              Retry
            </button>
          </div>
        )}

        {!data && !error && (
          <div aria-busy="true" aria-label="Loading dashboard data">
            <div className="stat-grid">
              {[0, 1, 2, 3].map((i) => (
                <div key={i} className="skeleton" style={{ height: 96 }} />
              ))}
            </div>
            <div className="skeleton" style={{ height: 240, marginTop: 20 }} />
            <div className="skeleton" style={{ height: 200, marginTop: 20 }} />
          </div>
        )}

        {data && (
          <>
            <nav className="dash-jumps" aria-label="Dashboard sections">
              <a href="#series-title">Traffic</a>
              <a href="#models-title">Model usage</a>
              <a href="#tenants-title">Tenant usage</a>
              <a href="#endpoints-title">Top endpoints</a>
              <a href="#logs-title">Request logs</a>
            </nav>
            {!data.hasData && (
              <p className="empty-note">
                No data in this range.{" "}
                {data.recentLogs.length > 0
                  ? "Recent events below sit outside the chart range."
                  : "No processed minutes or events are stored yet."}{" "}
                After a fresh start, raw events take about 2 minutes and the first
                one-minute metrics about 3–4 minutes to appear (Spark startup + 2-minute
                event-time watermark).
              </p>
            )}
            <div className="stat-grid">
              <div className="stat-card">
                <div className="stat-label">Requests · last 60 min</div>
                <div className="stat-value">{fmtNumber(data.totals?.requests)}</div>
                <div className="stat-sub">all tenants &amp; models</div>
              </div>
              <div className="stat-card">
                <div className="stat-label">Tokens · last 60 min</div>
                <div className="stat-value">{fmtNumber(data.totals?.tokens)}</div>
                <div className="stat-sub">input + output</div>
              </div>
              <div className="stat-card">
                <div className="stat-label">Est. cost · last 60 min</div>
                <div className="stat-value">{fmtCost(data.totals?.cost)}</div>
                <div className="stat-sub">at list token prices</div>
              </div>
              <div className="stat-card">
                <div className="stat-label">Error rate · last 60 min</div>
                <div className="stat-value">
                  {errorRate == null ? "—" : `${(errorRate * 100).toFixed(1)}%`}
                </div>
                <div className={`stat-sub${errorRate != null && errorRate >= 0.05 ? " stat-sub--warn" : ""}`}>
                  {errorRateNote}
                </div>
              </div>
            </div>

            <section className="panel" aria-labelledby="series-title">
              <div className="dash-panel-head">
                <h2 id="series-title">{metrics[metric]} per minute{metric === "cost" ? " (USD)" : ""}</h2>
                <div className="dash-controls" role="group" aria-label="Chart metric">
                  {Object.entries(metrics).map(([key, label]) => (
                    <button
                      key={key}
                      type="button"
                      className="btn"
                      aria-pressed={metric === key}
                      disabled={!data.hasData}
                      onClick={() => { setMetric(key); setSelectedPoint(null); }}
                    >
                      {label}
                    </button>
                  ))}
                </div>
              </div>
              {peak ? (
                <>
                  <p className="panel-sub">
                    Peak {fmtMetric(metric, peak[metric])} at {peak.label} UTC ·{" "}
                    {measuredPoints.length} of 60 minutes have data
                    {firstMeasuredAt != null ? ` since ${fmtClock(firstMeasuredAt)} UTC` : ""} ·{" "}
                    Empty slots are missing minutes
                  </p>
                  <p className="dash-chart-readout" aria-hidden="true">
                    {series[selectedIndex]?.label} UTC —{" "}
                    {series[selectedIndex] && selectedValue != null
                      ? fmtMetric(metric, selectedValue)
                      : "No data"}
                  </p>
                  <div
                    className="dash-chart"
                    role="group"
                    aria-label={`${metrics[metric]} per minute for the last 60 minutes. Peak ${fmtMetric(metric, peak[metric])} at ${peak.label} UTC. ${measuredPoints.length} of 60 minutes have data. Use arrow keys to inspect individual minutes.`}
                  >
                    <div className="dash-chart-scale" aria-hidden="true">
                      <span>{fmtAxis(metric, ceiling)}</span>
                      <span>{fmtAxis(metric, 0)}</span>
                    </div>
                    <div className="chart">
                      {series.map((point, index) => {
                        const value = point[metric];
                        const isZero = value === 0;
                        return (
                          <button
                            key={point.label}
                            type="button"
                            data-chart-index={index}
                            className={`dash-chart-slot${value == null ? " is-gap" : ""}${isZero ? " is-zero" : ""}${index === selectedIndex ? " is-selected" : ""}`}
                            aria-label={`${point.label} UTC: ${value == null ? "No data" : fmtMetric(metric, value)}`}
                            aria-pressed={index === selectedIndex}
                            tabIndex={index === selectedIndex ? 0 : -1}
                            onFocus={() => setSelectedPoint(index)}
                            onMouseEnter={() => setSelectedPoint(index)}
                            onClick={() => setSelectedPoint(index)}
                            onKeyDown={(event) => onChartKeyDown(event, index)}
                          >
                            {value != null && (
                              <span
                                className="bar"
                                aria-hidden="true"
                                style={{ height: isZero ? undefined : `${Math.max(value / ceiling * 100, 2)}%` }}
                              />
                            )}
                          </button>
                        );
                      })}
                    </div>
                    <div className="chart-axis" aria-hidden="true">
                      <span>{series[0]?.label} UTC</span>
                      <span>{series.at(-1)?.label} UTC</span>
                    </div>
                  </div>
                  <p className="dash-chart-legend">
                    Bar = value · Short tick = zero {metric === "cost" ? "estimated cost" : metric} · Hatched slot = no data · Arrow keys move between minutes
                  </p>
                  <div className="dash-controls">
                    <button
                      type="button"
                      className="btn"
                      aria-expanded={showChartTable}
                      aria-controls="chart-data-table"
                      onClick={() => setShowChartTable((open) => !open)}
                    >
                      {showChartTable ? "Hide data table" : "View as table"}
                    </button>
                  </div>
                  {showChartTable && (
                    <div className="table-wrap" id="chart-data-table" tabIndex={0} role="region" aria-label="Chart values as a table, scrollable">
                      <table className="data table--chart" aria-labelledby="series-title">
                        <thead>
                          <tr>
                            <th scope="col">Minute (UTC)</th>
                            <th scope="col" className="num">{metrics[metric]}</th>
                          </tr>
                        </thead>
                        <tbody>
                          {series.map((point) => (
                            <tr key={point.label}>
                              <td className="time">{point.label} UTC</td>
                              <td className="num">
                                {point[metric] == null ? "No data" : fmtMetric(metric, point[metric])}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </>
              ) : (
                <p className="empty-note">
                  {data.hasData
                    ? "No values for this metric in this range."
                    : "Nothing charted yet — minutes appear here as the pipeline writes them."}
                </p>
              )}
            </section>

            <section className="panel" aria-labelledby="models-title">
              <h2 id="models-title">Models</h2>
              <p className="panel-sub">
                Totals over the last 24 hours
                {data.modelsCoverage
                  ? ` · data since ${fmtTime(data.modelsCoverage.since)} UTC`
                  : ""}
                . Click a column heading to sort this table.
              </p>
              {data.models.length === 0 ? (
                <p className="empty-note">No model usage stored in the last 24 hours yet.</p>
              ) : (
                <div className="table-wrap" tabIndex={0} role="region" aria-label="Model usage table, scrollable sideways on small screens">
                  <table className="data table--models" aria-labelledby="models-title">
                    <thead>
                      <tr>
                        <th scope="col">Model</th>
                        {Object.entries(SORT_KEYS).map(([key, label]) => (
                          <th
                            key={key}
                            scope="col"
                            className="num"
                            aria-sort={modelSortKey === key ? (modelSortDir === "desc" ? "descending" : "ascending") : undefined}
                          >
                            <button type="button" className="dash-sort" onClick={() => pickSort(key)}>
                              {label}
                              {modelSortKey === key && (
                                <span aria-hidden="true"> {modelSortDir === "desc" ? "↓" : "↑"}</span>
                              )}
                            </button>
                          </th>
                        ))}
                        <th scope="col" className="num">Max latency (ms)</th>
                      </tr>
                    </thead>
                    <tbody>
                      {models.map((m) => (
                        <tr key={m.model}>
                          <td className="mono">{m.model}</td>
                          <td className="num">{nf.format(m.requests)}</td>
                          <td className="num">{nf.format(m.tokens)}</td>
                          <td className="num">{fmtCost(m.cost)}</td>
                          <td className="num">{nf.format(m.errors)}</td>
                          <td className="num">{fmtRate(m.errorRate)}</td>
                          <td className="num">{fmtMs(m.avgLatency)}</td>
                          <td className="num">{fmtMs(m.maxLatency)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>

            <section className="panel" aria-labelledby="tenants-title">
              <h2 id="tenants-title">Tenants</h2>
              <p className="panel-sub">
                Totals for the last 60 minutes — they reconcile with the stat cards above.
                Average latency is request-weighted across minutes. Click a column heading to sort this table.
              </p>
              {(data.tenants ?? []).length === 0 ? (
                <p className="empty-note">No tenant usage in the last 60 minutes yet.</p>
              ) : (
                <div className="table-wrap" tabIndex={0} role="region" aria-label="Tenant usage table, scrollable sideways on small screens">
                  <table className="data table--tenants" aria-labelledby="tenants-title">
                    <thead>
                      <tr>
                        <th scope="col">Tenant</th>
                        {Object.entries(SORT_KEYS).map(([key, label]) => (
                          <th
                            key={key}
                            scope="col"
                            className="num"
                            aria-sort={tenantSortKey === key ? (tenantSortDir === "desc" ? "descending" : "ascending") : undefined}
                          >
                            <button type="button" className="dash-sort" onClick={() => pickTenantSort(key)}>
                              {label}
                              {tenantSortKey === key && (
                                <span aria-hidden="true"> {tenantSortDir === "desc" ? "↓" : "↑"}</span>
                              )}
                            </button>
                          </th>
                        ))}
                        <th scope="col" className="num">Max latency (ms)</th>
                      </tr>
                    </thead>
                    <tbody>
                      {tenantRows.map((t) => (
                        <tr key={t.tenant}>
                          <td>{t.tenant}</td>
                          <td className="num">{nf.format(t.requests)}</td>
                          <td className="num">{nf.format(t.tokens)}</td>
                          <td className="num">{fmtCost(t.cost)}</td>
                          <td className="num">{nf.format(t.errors)}</td>
                          <td className="num">{fmtRate(t.errorRate)}</td>
                          <td className="num">{fmtMs(t.avgLatency)}</td>
                          <td className="num">{fmtMs(t.maxLatency)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>

            <section className="panel" aria-labelledby="endpoints-title">
              <h2 id="endpoints-title">
                Top endpoints{" "}
                <span
                  className="dash-estimated"
                  title="Approximate counts from Spark's Count-Min Sketch. Estimates can overstate the true count, are not exact, and are never combined across tenants, models, or windows."
                >
                  Estimated · Count-Min Sketch
                </span>
              </h2>
              <p className="panel-sub">
                Latest stored estimate per tenant and model. Each row stands alone — counts are
                approximate and are never combined between rows. Unique clients is an HLL++
                estimate for that row&apos;s window only, never summed across rows or windows.
                The selectors below apply to this panel only.
              </p>
              {endpointWindows.length === 0 ? (
                <p className="empty-note">No endpoint estimates stored yet.</p>
              ) : (
                <>
                  <div className="table-wrap" tabIndex={0} role="region" aria-label="Endpoint routing for every tenant and model, scrollable sideways on small screens">
                    <table className="data table--matrix" aria-labelledby="endpoints-title">
                      <thead>
                        <tr>
                          <th scope="col">Tenant</th>
                          <th scope="col">Model</th>
                          <th scope="col">Top endpoint</th>
                          <th scope="col" className="num">Est. requests</th>
                          <th
                            scope="col"
                            className="num"
                            title="HyperLogLog++ estimate of distinct clients for this row's window. Per-window only — never summed."
                          >
                            Est. unique clients
                          </th>
                          <th scope="col" className="num">Window ended</th>
                        </tr>
                      </thead>
                      <tbody>
                        {routingRows.map((row) => (
                          <tr key={`${row.tenant}-${row.model}`}>
                            <td>{row.tenant}</td>
                            <td className="mono">{row.model}</td>
                            <td className="mono">{row.top.endpoint}</td>
                            <td className="num">{fmtNumber(row.top.requests)}</td>
                            <td className="num">{fmtNumber(row.uniqueClients)}</td>
                            <td className="num">
                              {row.end ? `${fmtAge(row.end, now)}` : "—"}
                              <span className="table-sub">{row.end ? ` · ${fmtClock(row.end)} UTC` : ""}</span>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                  {ranking && (
                    <>
                      <div className="dash-controls dash-endpoint-controls">
                        <label>
                          Tenant{" "}
                          <select
                            value={tenant}
                            onChange={(e) => setEndpointSelection({ tenant: e.target.value })}
                          >
                            {tenants.map((name) => <option key={name}>{name}</option>)}
                          </select>
                        </label>
                        <label>
                          Model{" "}
                          <select
                            value={ranking.model}
                            onChange={(e) => setEndpointSelection({ tenant, model: e.target.value })}
                          >
                            {tenantWindows.map(({ model }) => <option key={model}>{model}</option>)}
                          </select>
                        </label>
                      </div>
                      <p className="panel-sub">
                        {ranking.model} for {ranking.tenant} · Window ended {fmtTime(ranking.end)} UTC ({fmtAge(ranking.end, now)})
                        {ranking.uniqueClients != null && (
                          <> · HLL++ unique clients in this window: {fmtNumber(ranking.uniqueClients)}</>
                        )}
                      </p>
                      <div className="table-wrap" tabIndex={0} role="region" aria-label="Estimated endpoint ranking for the selected tenant and model, scrollable">
                        <table className="data table--endpoints" aria-labelledby="endpoints-title">
                          <thead>
                            <tr>
                              <th scope="col" className="num">Rank</th>
                              <th scope="col">Endpoint</th>
                              <th scope="col" className="num">Estimated requests</th>
                            </tr>
                          </thead>
                          <tbody>
                            {ranking.endpoints.map((row) => (
                              <tr key={row.endpoint}>
                                <td className="num">{row.rank || "—"}</td>
                                <td className="mono">{row.endpoint}</td>
                                <td className="num">{fmtNumber(row.requests)}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    </>
                  )}
                </>
              )}
            </section>

            <section className="panel" aria-labelledby="logs-title">
              <div className="dash-panel-head">
                <h2 id="logs-title">Recent requests</h2>
                {data.recentLogs.length > 0 && (
                  <div className="dash-controls" role="group" aria-label="Filter loaded logs">
                    <button type="button" className="btn" aria-pressed={!errorsOnly} onClick={() => setErrorsOnly(false)}>All</button>
                    <button type="button" className="btn" aria-pressed={errorsOnly} onClick={() => setErrorsOnly(true)}>Errors</button>
                  </div>
                )}
              </div>
              {data.recentLogs.length > 0 && (
                <p className="panel-sub">
                  {data.recentLogs.length} most recent events (up to 15), independent of the chart
                  range. Filters affect only these rows.
                </p>
              )}
              {data.recentLogs.length === 0 ? (
                <p className="empty-note">No request events stored yet.</p>
              ) : logs.length === 0 ? (
                <p className="empty-note">No errors among the loaded events.</p>
              ) : (
                <>
                  <p className="table-hint">On narrow screens, scroll this table sideways to see latency and cost.</p>
                  <div className="table-wrap" tabIndex={0} role="region" aria-label="Recent request events table, scrollable sideways on small screens">
                    <table className="data table--logs" aria-labelledby="logs-title">
                      <thead>
                        <tr>
                          <th scope="col">Timestamp (UTC)</th>
                          <th scope="col">Model</th>
                          <th scope="col">Status</th>
                          <th scope="col" className="num">Latency</th>
                          <th scope="col" className="num">Est. cost</th>
                        </tr>
                      </thead>
                      <tbody>
                        {logs.map((r) => {
                          const open = expandedLog === r._id;
                          const detailId = `log-detail-${String(r._id).replace(/[^a-zA-Z0-9_-]/g, "")}`;
                          return (
                            <Fragment key={r._id}>
                              <tr>
                                <td className="time">
                                  <button
                                    type="button"
                                    className="dash-sort"
                                    aria-expanded={open}
                                    aria-controls={detailId}
                                    aria-label={`${open ? "Hide" : "Show"} details for ${r.model} via ${r.endpoint ?? "unknown endpoint"}, status ${r.statusCode ?? "unknown"}, at ${fmtTime(r.timestamp)} UTC, event ${shortId(r._id)}`}
                                    onClick={() => setExpandedLog(open ? null : r._id)}
                                  >
                                    <span aria-hidden="true">{open ? "−" : "+"} </span>
                                    {fmtTime(r.timestamp)}
                                  </button>
                                </td>
                                <td className="mono">{r.model}</td>
                                <td>{r.statusCode == null ? "—" : <span className={chipClass(r.statusCode)}>{r.statusCode}</span>}</td>
                                <td className="num">{r.latencyMs == null ? "—" : `${fmtNumber(r.latencyMs)} ms`}</td>
                                <td className="num">{fmtCost(r.estimated_cost_usd, 4)}</td>
                              </tr>
                              {open && (
                                <tr className="dash-log-detail" id={detailId}>
                                  <td colSpan={5}>
                                    <dl className="dash-freshness">
                                      <div><dt>Tenant</dt><dd>{r.tenantId ?? "—"}</dd></div>
                                      <div><dt>Endpoint</dt><dd className="mono">{r.endpoint ?? "—"}</dd></div>
                                      <div><dt>Client ID</dt><dd className="mono">{r.clientId ?? "—"}</dd></div>
                                      <div><dt>Input tokens</dt><dd>{fmtNumber(r.inputTokens)}</dd></div>
                                      <div><dt>Output tokens</dt><dd>{fmtNumber(r.outputTokens)}</dd></div>
                                      <div><dt>Event ID</dt><dd className="mono">{shortId(r._id)}</dd></div>
                                    </dl>
                                  </td>
                                </tr>
                              )}
                            </Fragment>
                          );
                        })}
                      </tbody>
                    </table>
                  </div>
                </>
              )}
            </section>
          </>
        )}
      </main>
    </>
  );
}
