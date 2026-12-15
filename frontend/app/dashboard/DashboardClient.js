"use client";

import {
  Fragment, memo, useCallback, useEffect, useMemo, useRef, useState,
} from "react";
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
const STALE_AFTER_MS = 3 * 60_000;
const SSE_COALESCE_MS = 1000;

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

// Render instrumentation for verification: unaffected memoized sections do
// not re-render when only one section's data changes.
function countRender(name) {
  if (typeof window === "undefined") return;
  const counts = (window.__dashRenders ??= {});
  counts[name] = (counts[name] ?? 0) + 1;
}

const StatsGrid = memo(function StatsGrid({ totals, errorRate, errorRateNote }) {
  countRender("stats");
  return (
    <div className="stat-grid">
      <div className="stat-card">
        <div className="stat-label">Requests · last 60 min</div>
        <div className="stat-value">{fmtNumber(totals?.requests)}</div>
        <div className="stat-sub">all tenants &amp; models</div>
      </div>
      <div className="stat-card">
        <div className="stat-label">Tokens · last 60 min</div>
        <div className="stat-value">{fmtNumber(totals?.tokens)}</div>
        <div className="stat-sub">input + output</div>
      </div>
      <div className="stat-card">
        <div className="stat-label">Est. cost · last 60 min</div>
        <div className="stat-value">{fmtCost(totals?.cost)}</div>
        <div className="stat-sub">at list token prices</div>
      </div>
      <div className="stat-card">
        <div className="stat-label">Error rate · last 60 min</div>
        <div className="stat-value">
          {errorRate == null ? "—" : (
            <Link href="/logs?issue=error&preset=1h" title="Inspect error requests">
              {(errorRate * 100).toFixed(1)}%
            </Link>
          )}
        </div>
        <div className={`stat-sub${errorRate != null && errorRate >= 0.05 ? " stat-sub--warn" : ""}`}>
          {errorRateNote}
        </div>
      </div>
    </div>
  );
});

const TrafficPanel = memo(function TrafficPanel({ series, hasData, rangeStart, metric, onMetricChange }) {
  countRender("traffic");
  const [selectedPoint, setSelectedPoint] = useState(null);
  const [showChartTable, setShowChartTable] = useState(false);
  const points = series ?? [];
  const measuredPoints = points
    .map((point, index) => ({ ...point, index }))
    .filter((point) => point[metric] != null);
  const peak = measuredPoints.reduce(
    (best, point) => (!best || point[metric] > best[metric] ? point : best), null,
  );
  const ceiling = peak?.[metric] || (metric === "cost" ? 0.01 : 1);
  const firstMeasuredAt = rangeStart != null && measuredPoints.length
    ? rangeStart + measuredPoints[0].index * 60_000 : null;
  const selectedIndex = selectedPoint != null && points[selectedPoint]
    ? selectedPoint
    : (peak?.index ?? measuredPoints[measuredPoints.length - 1]?.index ?? 0);
  const selectedValue = points[selectedIndex]?.[metric];

  function focusPoint(index) {
    document.querySelector(`[data-chart-index="${index}"]`)?.focus();
  }
  function onChartKeyDown(event, index) {
    let next = null;
    if (event.key === "ArrowRight") next = Math.min(points.length - 1, index + 1);
    else if (event.key === "ArrowLeft") next = Math.max(0, index - 1);
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = points.length - 1;
    if (next == null) return;
    event.preventDefault();
    setSelectedPoint(next);
    focusPoint(next);
  }

  return (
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
              disabled={!hasData}
              onClick={() => { onMetricChange(key); setSelectedPoint(null); }}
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
            {points[selectedIndex]?.label} UTC —{" "}
            {points[selectedIndex] && selectedValue != null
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
              {points.map((point, index) => {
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
              <span>{points[0]?.label} UTC</span>
              <span>{points.at(-1)?.label} UTC</span>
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
                  {points.map((point) => (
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
          {hasData
            ? "No values for this metric in this range."
            : "Nothing charted yet — minutes appear here as the pipeline writes them."}
        </p>
      )}
    </section>
  );
});

function SortableHead({ sortKey, sortDir, onSort }) {
  return Object.entries(SORT_KEYS).map(([key, label]) => (
    <th
      key={key}
      scope="col"
      className="num"
      aria-sort={sortKey === key ? (sortDir === "desc" ? "descending" : "ascending") : undefined}
    >
      <button type="button" className="dash-sort" onClick={() => onSort(key)}>
        {label}
        {sortKey === key && (
          <span aria-hidden="true"> {sortDir === "desc" ? "↓" : "↑"}</span>
        )}
      </button>
    </th>
  ));
}

const ModelsPanel = memo(function ModelsPanel({ rows, coverage, sortKey, sortDir, onSort }) {
  countRender("models");
  const models = useMemo(() => {
    const direction = sortDir === "desc" ? -1 : 1;
    return [...(rows ?? [])].sort((a, b) =>
      direction * ((a[sortKey] ?? -1) - (b[sortKey] ?? -1)) || a.model.localeCompare(b.model));
  }, [rows, sortKey, sortDir]);
  return (
    <section className="panel" aria-labelledby="models-title">
      <h2 id="models-title">Models</h2>
      <p className="panel-sub">
        Totals over the last 24 hours
        {coverage ? ` · data since ${fmtTime(coverage.since)} UTC` : ""}
        . Click a column heading to sort this table.
      </p>
      {(rows ?? []).length === 0 ? (
        <p className="empty-note">No model usage stored in the last 24 hours yet.</p>
      ) : (
        <div className="table-wrap" tabIndex={0} role="region" aria-label="Model usage table, scrollable sideways on small screens">
          <table className="data table--models" aria-labelledby="models-title">
            <thead>
              <tr>
                <th scope="col">Model</th>
                <SortableHead sortKey={sortKey} sortDir={sortDir} onSort={onSort} />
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
                  <td className="num">
                    <Link href={`/logs?issue=slow&model=${encodeURIComponent(m.model)}`} title="Inspect slow requests for this model">
                      {fmtMs(m.avgLatency)}
                    </Link>
                  </td>
                  <td className="num">{fmtMs(m.maxLatency)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
});

const TenantsPanel = memo(function TenantsPanel({ rows, sortKey, sortDir, onSort }) {
  countRender("tenants");
  const tenantsRows = useMemo(() => {
    const direction = sortDir === "desc" ? -1 : 1;
    return [...(rows ?? [])].sort((a, b) =>
      direction * ((a[sortKey] ?? -1) - (b[sortKey] ?? -1)) || a.tenant.localeCompare(b.tenant));
  }, [rows, sortKey, sortDir]);
  return (
    <section className="panel" aria-labelledby="tenants-title">
      <h2 id="tenants-title">Tenants</h2>
      <p className="panel-sub">
        Totals for the last 60 minutes — they reconcile with the stat cards above.
        Average latency is request-weighted across minutes. Click a column heading to sort this table.
      </p>
      {(rows ?? []).length === 0 ? (
        <p className="empty-note">No tenant usage in the last 60 minutes yet.</p>
      ) : (
        <div className="table-wrap" tabIndex={0} role="region" aria-label="Tenant usage table, scrollable sideways on small screens">
          <table className="data table--tenants" aria-labelledby="tenants-title">
            <thead>
              <tr>
                <th scope="col">Tenant</th>
                <SortableHead sortKey={sortKey} sortDir={sortDir} onSort={onSort} />
                <th scope="col" className="num">Max latency (ms)</th>
              </tr>
            </thead>
            <tbody>
              {tenantsRows.map((t) => (
                <tr key={t.tenant}>
                  <td>
                    <Link href={`/logs?tenant=${encodeURIComponent(t.tenant)}&preset=1h`} title="Inspect this tenant's requests">
                      {t.tenant}
                    </Link>
                  </td>
                  <td className="num">{nf.format(t.requests)}</td>
                  <td className="num">{nf.format(t.tokens)}</td>
                  <td className="num">{fmtCost(t.cost)}</td>
                  <td className="num">{nf.format(t.errors)}</td>
                  <td className="num">{fmtRate(t.errorRate)}</td>
                  <td className="num">
                    <Link href={`/logs?issue=slow&tenant=${encodeURIComponent(t.tenant)}`} title="Inspect slow requests for this tenant">
                      {fmtMs(t.avgLatency)}
                    </Link>
                  </td>
                  <td className="num">{fmtMs(t.maxLatency)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
});

const EndpointsPanel = memo(function EndpointsPanel({ endpointWindows, selection, onSelect, asOf }) {
  countRender("endpoints");
  const windows = endpointWindows ?? [];
  const tenants = [...new Set(windows.map((row) => row.tenant))];
  const tenant = tenants.includes(selection?.tenant) ? selection.tenant : tenants[0];
  const tenantWindows = windows.filter((row) => row.tenant === tenant);
  const ranking = tenantWindows.find((row) => row.model === selection?.model) ?? tenantWindows[0];
  const routingRows = useMemo(() => windows
    .map((row) => ({ ...row, top: row.endpoints?.[0] ?? null }))
    .filter((row) => row.top), [windows]);
  return (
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
      {windows.length === 0 ? (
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
                      {row.end ? `${fmtAge(row.end, asOf)}` : "—"}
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
                    onChange={(e) => onSelect({ tenant: e.target.value })}
                  >
                    {tenants.map((name) => <option key={name}>{name}</option>)}
                  </select>
                </label>
                <label>
                  Model{" "}
                  <select
                    value={ranking.model}
                    onChange={(e) => onSelect({ tenant, model: e.target.value })}
                  >
                    {tenantWindows.map(({ model }) => <option key={model}>{model}</option>)}
                  </select>
                </label>
              </div>
              <p className="panel-sub">
                {ranking.model} for {ranking.tenant} · Window ended {fmtTime(ranking.end)} UTC ({fmtAge(ranking.end, asOf)})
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
  );
});

const LogsPanel = memo(function LogsPanel({ recentLogs, errorsOnly, onFilter }) {
  countRender("logs");
  const [expandedLog, setExpandedLog] = useState(null);
  const logs = useMemo(() => (recentLogs ?? [])
    .filter((row) => !errorsOnly || row.statusCode >= 400), [recentLogs, errorsOnly]);
  return (
    <section className="panel" aria-labelledby="logs-title">
      <div className="dash-panel-head">
        <h2 id="logs-title">Recent requests</h2>
        {(recentLogs ?? []).length > 0 && (
          <div className="dash-controls" role="group" aria-label="Filter loaded logs">
            <button type="button" className="btn" aria-pressed={!errorsOnly} onClick={() => onFilter(false)}>All</button>
            <button type="button" className="btn" aria-pressed={errorsOnly} onClick={() => onFilter(true)}>Errors</button>
          </div>
        )}
      </div>
      {(recentLogs ?? []).length > 0 && (
        <p className="panel-sub">
          {recentLogs.length} most recent events (up to 15), independent of the chart
          range. Filters affect only these rows.
        </p>
      )}
      {(recentLogs ?? []).length === 0 ? (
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
  );
});

const PROBLEM_PAGE_SIZE = 10;
// Mirrors PROBLEM_LIMIT in lib/queries.js (server-only module).
const PROBLEM_LIMIT_LABEL = 50;
// Mirrors SLOW_LATENCY_MS in lib/queries.js (server-only module).
const SLOW_FALLBACK_MS = 5000;

function problemKinds(row, threshold) {
  const kinds = [];
  if (row.statusCode != null && row.statusCode !== 200) kinds.push("error");
  if (row.latencyMs != null && row.latencyMs >= threshold) kinds.push("slow");
  if (row.is_possible_duplicate) kinds.push("duplicate");
  return kinds;
}

const ProblemsPanel = memo(function ProblemsPanel({ rows, threshold }) {
  countRender("problems");
  const [filter, setFilter] = useState("all");
  const [sortKey, setSortKey] = useState("timestamp");
  const [sortDir, setSortDir] = useState("desc");
  const [page, setPage] = useState(0);
  const [expandedId, setExpandedId] = useState(null);
  const list = useMemo(() => (rows ?? []).filter((row) => {
    const kinds = problemKinds(row, threshold);
    if (filter === "all") return true;
    if (filter === "other") return kinds.length === 0;
    return kinds.includes(filter);
  }), [rows, threshold, filter]);
  const sorted = useMemo(() => [...list].sort((a, b) => {
    const av = a[sortKey] ?? -1;
    const bv = b[sortKey] ?? -1;
    const dir = sortDir === "desc" ? -1 : 1;
    return dir * (av - bv) || String(a.requestId ?? "").localeCompare(String(b.requestId ?? ""));
  }), [list, sortKey, sortDir]);
  const pages = Math.max(1, Math.ceil(sorted.length / PROBLEM_PAGE_SIZE));
  const current = Math.min(page, pages - 1);
  const visible = sorted.slice(current * PROBLEM_PAGE_SIZE, (current + 1) * PROBLEM_PAGE_SIZE);
  const counts = useMemo(() => {
    const out = { all: (rows ?? []).length, error: 0, slow: 0, duplicate: 0 };
    for (const row of rows ?? []) {
      for (const kind of problemKinds(row, threshold)) out[kind] += 1;
    }
    return out;
  }, [rows, threshold]);

  return (
    <section className="panel" aria-labelledby="problems-title">
      <div className="dash-panel-head">
        <h2 id="problems-title">Problematic requests</h2>
        <div className="dash-controls" role="group" aria-label="Filter problematic requests">
          {[
            ["all", `All ${counts.all}`],
            ["error", `Errors ${counts.error}`],
            ["slow", `Slow ${counts.slow}`],
            ["duplicate", `Duplicates ${counts.duplicate}`],
          ].map(([value, label]) => (
            <button
              key={value}
              type="button"
              className="btn"
              aria-pressed={filter === value}
              onClick={() => { setFilter(value); setPage(0); }}
            >
              {label}
            </button>
          ))}
        </div>
      </div>
      <p className="panel-sub">
        Individual records from raw_request_logs: non-200 status, latency ≥ {fmtMs(threshold)} ms,
        or a possible duplicate. No error-message field is stored in the source documents.
        Up to {PROBLEM_LIMIT_LABEL} most recent matches are kept.
      </p>
      {sorted.length === 0 ? (
        <p className="empty-note">No problematic requests in the loaded records.</p>
      ) : (
        <>
          <p className="table-hint">On narrow screens, scroll this table sideways to see all columns.</p>
          <div className="table-wrap" tabIndex={0} role="region" aria-label="Problematic requests table, scrollable sideways on small screens">
            <table className="data table--problems" aria-labelledby="problems-title">
              <thead>
                <tr>
                  <th scope="col" className="num">
                    <button type="button" className="dash-sort" onClick={() => {
                      if (sortKey === "timestamp") setSortDir((d) => (d === "desc" ? "asc" : "desc"));
                      else { setSortKey("timestamp"); setSortDir("desc"); }
                    }}>
                      Timestamp (UTC){sortKey === "timestamp" ? (sortDir === "desc" ? " ↓" : " ↑") : ""}
                    </button>
                  </th>
                  <th scope="col">Request ID</th>
                  <th scope="col">Tenant</th>
                  <th scope="col">Endpoint</th>
                  <th scope="col">Model</th>
                  <th scope="col">HTTP status</th>
                  <th scope="col" className="num">
                    <button type="button" className="dash-sort" onClick={() => {
                      if (sortKey === "latencyMs") setSortDir((d) => (d === "desc" ? "asc" : "desc"));
                      else { setSortKey("latencyMs"); setSortDir("desc"); }
                    }}>
                      Latency{sortKey === "latencyMs" ? (sortDir === "desc" ? " ↓" : " ↑") : ""}
                    </button>
                  </th>
                  <th scope="col">Issue</th>
                </tr>
              </thead>
              <tbody>
                {visible.map((r) => {
                  const open = expandedId === r._id;
                  const detailId = `problem-detail-${String(r._id).replace(/[^a-zA-Z0-9_-]/g, "")}`;
                  const kinds = problemKinds(r, threshold);
                  const slow = kinds.includes("slow");
                  return (
                    <Fragment key={r._id}>
                      <tr>
                        <td className="time">
                          <button
                            type="button"
                            className="dash-sort"
                            aria-expanded={open}
                            aria-controls={detailId}
                            aria-label={`${open ? "Hide" : "Show"} details for request ${shortId(r.requestId ?? r._id)} at ${fmtTime(r.timestamp)} UTC`}
                            onClick={() => setExpandedId(open ? null : r._id)}
                          >
                            <span aria-hidden="true">{open ? "−" : "+"} </span>
                            {fmtTime(r.timestamp)}
                          </button>
                        </td>
                        <td className="mono">{shortId(r.requestId ?? r._id)}</td>
                        <td>{r.tenantId ?? "—"}</td>
                        <td className="mono">{r.endpoint ?? "—"}</td>
                        <td className="mono">{r.model ?? "—"}</td>
                        <td>
                          {r.statusCode == null ? "—" : (
                            <span className={chipClass(r.statusCode)}>{r.statusCode}</span>
                          )}
                        </td>
                        <td className={`num${slow ? " latency-slow" : ""}`}>
                          {r.latencyMs == null ? "—" : `${fmtNumber(r.latencyMs)} ms`}
                        </td>
                        <td>
                          {kinds.length === 0 ? "—" : kinds.map((kind) => (
                            <span key={kind} className={`dash-issue issue-${kind}`}>
                              {kind === "error" ? `HTTP ${r.statusCode ?? "error"}` : kind === "slow" ? "slow" : "possible duplicate"}
                            </span>
                          ))}
                        </td>
                      </tr>
                      {open && (
                        <tr className="dash-log-detail" id={detailId}>
                          <td colSpan={8}>
                            <dl className="dash-freshness">
                              <div><dt>Request ID</dt><dd className="mono">{r.requestId ?? "—"}</dd></div>
                              <div><dt>Timestamp (UTC)</dt><dd>{fmtTime(r.timestamp)}</dd></div>
                              <div><dt>Tenant</dt><dd>{r.tenantId ?? "—"}</dd></div>
                              <div><dt>Client ID</dt><dd className="mono">{r.clientId ?? "—"}</dd></div>
                              <div><dt>Endpoint</dt><dd className="mono">{r.endpoint ?? "—"}</dd></div>
                              <div><dt>Model</dt><dd className="mono">{r.model ?? "—"}</dd></div>
                              <div><dt>HTTP status</dt><dd>{r.statusCode ?? "—"}</dd></div>
                              <div><dt>Latency</dt><dd>{r.latencyMs == null ? "—" : `${fmtNumber(r.latencyMs)} ms`}</dd></div>
                              <div><dt>Input tokens</dt><dd>{fmtNumber(r.inputTokens)}</dd></div>
                              <div><dt>Output tokens</dt><dd>{fmtNumber(r.outputTokens)}</dd></div>
                              <div><dt>Est. cost</dt><dd>{fmtCost(r.estimated_cost_usd, 4)}</dd></div>
                              <div><dt>Possible duplicate</dt><dd>{r.is_possible_duplicate ? "yes" : "no"}</dd></div>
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
          <div className="dash-controls dash-pagination">
            <button
              type="button"
              className="btn"
              disabled={current === 0}
              onClick={() => setPage((p) => Math.max(0, p - 1))}
            >
              Previous
            </button>
            <span className="table-sub">Page {current + 1} of {pages}</span>
            <button
              type="button"
              className="btn"
              disabled={current >= pages - 1}
              onClick={() => setPage((p) => Math.min(pages - 1, p + 1))}
            >
              Next
            </button>
          </div>
        </>
      )}
    </section>
  );
});

// Isolated UI control: local scroll visibility only, no dashboard data or requests.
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

export default function DashboardClient({ email }) {
  const router = useRouter();
  const [traffic, setTraffic] = useState(null);
  const [models, setModels] = useState(null);
  const [tenants, setTenants] = useState(null);
  const [endpoints, setEndpoints] = useState(null);
  const [logs, setLogs] = useState(null);
  const [problems, setProblems] = useState(null);
  const [fetchedAt, setFetchedAt] = useState(null);
  const [error, setError] = useState(null);
  const [refreshing, setRefreshing] = useState(false);
  const [now, setNow] = useState(() => Date.now());
  const [paused, setPaused] = useState(false);
  const pausedRef = useRef(false);
  const pendingLoad = useRef(false);
  const [metric, setMetric] = useState("requests");
  const [modelSortKey, setModelSortKey] = useState("requests");
  const [modelSortDir, setModelSortDir] = useState("desc");
  const [tenantSortKey, setTenantSortKey] = useState("requests");
  const [tenantSortDir, setTenantSortDir] = useState("desc");
  const [errorsOnly, setErrorsOnly] = useState(false);
  const [endpointSelection, setEndpointSelection] = useState({});
  const urlReady = useRef(false);
  const seq = useRef({ analytics: 0, logs: 0 });
  const inFlight = useRef(new Set());
  const dirty = useRef(new Set());
  const queued = useRef(new Set());
  const coalesceTimer = useRef(null);
  const eventSourceRef = useRef(null);
  const jumpsRef = useRef(null);

  const applyFull = useCallback((json) => {
    setTraffic({
      hasData: json.hasData, range: json.range, latestWindow: json.latestWindow,
      totals: json.totals, series: json.series,
    });
    setModels({ models: json.models, modelsCoverage: json.modelsCoverage });
    setTenants({ tenants: json.tenants });
    setEndpoints({ endpointWindows: json.endpointWindows, asOf: Date.now() });
    setLogs({ recentLogs: json.recentLogs });
    setProblems({ problematicLogs: json.problematicLogs, slowThresholdMs: json.slowThresholdMs });
    setFetchedAt(new Date());
    countRender("full-load");
  }, []);

  const loadFull = useCallback(async () => {
    if (pendingLoad.current) return;
    pendingLoad.current = true;
    setRefreshing(true);
    try {
      const res = await fetch("/api/dashboard", { cache: "no-store" });
      if (res.status === 401) { router.push("/login"); return; }
      if (!res.ok) throw new Error(`bad response ${res.status}`);
      applyFull(await res.json());
      setError(null);
    } catch {
      setError("Couldn't load dashboard data. Check your connection and try again.");
    } finally {
      pendingLoad.current = false;
      setRefreshing(false);
    }
  }, [applyFull, router]);

  const fetchSection = useCallback(async (section) => {
    if (inFlight.current.has(section)) {
      dirty.current.add(section);
      return;
    }
    inFlight.current.add(section);
    const ticket = ++seq.current[section];
    try {
      const res = await fetch(`/api/dashboard?section=${section}`, { cache: "no-store" });
      if (res.status === 401) { router.push("/login"); return; }
      if (!res.ok) throw new Error(`bad response ${res.status}`);
      const json = await res.json();
      if (ticket !== seq.current[section]) return; // discard stale response
      if (section === "analytics") {
        setTraffic({
          hasData: json.hasData, range: json.range, latestWindow: json.latestWindow,
          totals: json.totals, series: json.series,
        });
        setModels({ models: json.models, modelsCoverage: json.modelsCoverage });
        setTenants({ tenants: json.tenants });
        setEndpoints({ endpointWindows: json.endpointWindows, asOf: Date.now() });
      } else if (section === "logs") {
        setLogs({ recentLogs: json.recentLogs });
      } else if (section === "problems") {
        setProblems({ problematicLogs: json.problematicLogs, slowThresholdMs: json.slowThresholdMs });
      }
      setFetchedAt(new Date());
      setError(null);
    } catch {
      setError("Couldn't refresh dashboard data. The last values are still shown.");
    } finally {
      inFlight.current.delete(section);
      if (dirty.current.delete(section)) fetchSection(section);
    }
  }, [router]);

  // SSE replaces the old 30-second interval. Events only name what changed.
  useEffect(() => {
    loadFull();
    const source = new EventSource("/api/dashboard/stream");
    eventSourceRef.current = source;
    const flush = () => {
      coalesceTimer.current = null;
      if (pausedRef.current) { queued.current.clear(); return; }
      const sections = [...queued.current];
      queued.current.clear();
      sections.forEach(fetchSection);
    };
    const schedule = (section) => {
      if (pausedRef.current) return;
      queued.current.add(section);
      if (!coalesceTimer.current) {
        coalesceTimer.current = setTimeout(flush, SSE_COALESCE_MS);
      }
    };
    source.addEventListener("analytics", () => schedule("analytics"));
    source.addEventListener("logs", () => schedule("logs"));
    source.addEventListener("problems", () => schedule("problems"));
    const onVisible = () => {
      if (!document.hidden && !pausedRef.current) fetchSection("analytics");
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      source.close();
      eventSourceRef.current = null;
      document.removeEventListener("visibilitychange", onVisible);
      if (coalesceTimer.current) clearTimeout(coalesceTimer.current);
    };
  }, [fetchSection, loadFull]);

  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(t);
  }, []);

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
      queued.current.clear();
      fetchSection("analytics");
      fetchSection("logs");
      fetchSection("problems");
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

  const series = traffic?.series ?? [];
  const rangeStart = toMs(traffic?.range?.start);
  const latestEnd = traffic?.latestWindow?.end ?? traffic?.latestWindow?.start ?? null;
  const lastLogAt = (logs?.recentLogs ?? []).reduce((latest, row) => {
    const t = toMs(row.timestamp);
    return t != null && (latest == null || t > latest) ? t : latest;
  }, null);
  const signalMs = [toMs(latestEnd), lastLogAt]
    .filter((value) => value != null)
    .reduce((latest, value) => (latest == null || value > latest ? value : latest), null);
  const signalAge = signalMs != null ? now - signalMs : null;
  const loaded = traffic !== null || logs !== null;

  // Navigation presentation only: an IntersectionObserver marks the visible
  // section and keeps the active link visible in the horizontal strip.
  useEffect(() => {
    const nav = jumpsRef.current;
    if (!nav || !loaded) return undefined;
    const links = [...nav.querySelectorAll('a[href^="#"]')];
    const ids = links.map((link) => link.getAttribute("href").slice(1));
    const header = nav.closest("main")?.previousElementSibling;
    const panels = ids.map((id) => document.getElementById(id)?.closest("section"));
    let observer;
    let activeId;
    let syncActive;
    let frame;
    const onScroll = () => {
      if (frame) return;
      frame = requestAnimationFrame(() => { frame = null; syncActive?.(); });
    };

    const activate = (id) => {
      if (id === activeId) return;
      activeId = id;
      let activeLink = null;
      links.forEach((link) => {
        const match = link.getAttribute("href") === `#${id}`;
        if (match) {
          link.setAttribute("aria-current", "true");
          activeLink = link;
        } else {
          link.removeAttribute("aria-current");
        }
      });
      if (activeLink && nav.scrollWidth > nav.clientWidth) {
        const strip = nav.getBoundingClientRect();
        const item = activeLink.getBoundingClientRect();
        if (item.left < strip.left) nav.scrollLeft += item.left - strip.left;
        else if (item.right > strip.right) nav.scrollLeft += item.right - strip.right;
      }
    };

    const build = () => {
      observer?.disconnect();
      const headerHeight = header?.offsetHeight ?? 61;
      const navHeight = nav.offsetHeight;
      nav.parentElement.style.setProperty("--dash-nav-top", `${headerHeight}px`);
      nav.parentElement.style.setProperty("--dash-nav-height", `${navHeight}px`);
      // A narrow activation band below both sticky rows. When the band is in
      // a gap, retain the preceding panel rather than toggling the indicator.
      const line = Math.min(headerHeight + navHeight + 16, window.innerHeight - 2);
      syncActive = () => activate(ids.findLast((_, i) =>
        panels[i] && panels[i].getBoundingClientRect().top <= line + 2));
      observer = new IntersectionObserver(syncActive, {
        rootMargin: `-${line}px 0px -${window.innerHeight - line - 2}px 0px`,
        threshold: 0,
      });
      panels.forEach((panel) => { if (panel) observer.observe(panel); });
      syncActive();
    };

    build();
    window.addEventListener("scrollend", onScroll, { passive: true });
    const sizes = new ResizeObserver(build);
    if (header) sizes.observe(header);
    sizes.observe(nav);
    window.addEventListener("resize", build);
    return () => {
      sizes.disconnect();
      observer?.disconnect();
      window.removeEventListener("scrollend", onScroll);
      if (frame) cancelAnimationFrame(frame);
      window.removeEventListener("resize", build);
    };
  }, [loaded]);
  const pipelineState = !loaded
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
      ? (loaded ? "Showing last available data" : "Data unavailable")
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
  const liveAnnouncement = pipelineState === "stale"
    ? `Pipeline looks delayed. Latest processed minute ended ${fmtAge(latestEnd, now)}.`
    : pipelineState === "nodata"
      ? "No pipeline data has been stored yet."
      : "";
  const errorRate = traffic?.totals?.errorRate;
  const errorRateNote = errorRate == null
    ? "4xx + 5xx share"
    : errorRate >= 0.1
      ? "High · 4xx + 5xx share (alerts at ≥10%)"
      : errorRate >= 0.05
        ? "Elevated · 4xx + 5xx share (alerts at ≥10%)"
        : "4xx + 5xx share";
  const measuredCount = series.filter((point) => point[metric] != null).length;
  const firstMeasuredAt = rangeStart != null
    ? rangeStart + (series.findIndex((point) => point[metric] != null) * 60_000) : null;

  const pickSort = useCallback((key) => {
    if (key === modelSortKey) setModelSortDir((dir) => (dir === "desc" ? "asc" : "desc"));
    else { setModelSortKey(key); setModelSortDir("desc"); }
  }, [modelSortKey]);
  const pickTenantSort = useCallback((key) => {
    if (key === tenantSortKey) setTenantSortDir((dir) => (dir === "desc" ? "asc" : "desc"));
    else { setTenantSortKey(key); setTenantSortDir("desc"); }
  }, [tenantSortKey]);
  const setErrorsFilter = useCallback((value) => setErrorsOnly(value), []);
  const setEndpointSelectionStable = useCallback((value) => setEndpointSelection(value), []);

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
            <Link href="/logs" style={{ alignSelf: "center" }}>
              Logs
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
              onClick={loadFull}
            >
              {refreshing ? "Refreshing…" : error ? "Retry refresh" : "Refresh now"}
            </button>
          </div>
        </div>
        <p className="dash-refresh-note">
          {paused
            ? "Live updates are paused — the view will not update until you resume."
            : "Live updates are delivered from MongoDB change streams (no polling)."}
        </p>

        <dl className="dash-freshness" aria-label="Data freshness">
          <div>
            <dt>Chart range</dt>
            <dd>
              Last 60 minutes · {measuredCount} of 60 minutes have data
              {firstMeasuredAt != null && measuredCount > 0 ? ` since ${fmtClock(firstMeasuredAt)} UTC` : ""}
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
              {loaded && ` Showing values from the last successful check${fetchedAt ? ` at ${fmtTime(fetchedAt)} UTC` : ""}.`}
            </p>
            <button type="button" className="btn" onClick={loadFull} disabled={refreshing}>
              Retry
            </button>
          </div>
        )}

        {!loaded && !error && (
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

        {loaded && (
          <>
            <nav className="dash-jumps" aria-label="Dashboard sections" ref={jumpsRef} onClick={(event) => {
              if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
              const hash = event.target.closest('a[href^="#"]')?.hash;
              const heading = hash && document.getElementById(hash.slice(1));
              if (!heading) return;
              event.preventDefault();
              if (window.location.hash !== hash) window.history.pushState(null, "", hash);
              heading.setAttribute("tabindex", "-1");
              heading.focus({ preventScroll: true });
              heading.scrollIntoView({ behavior: "instant", block: "start" });
            }}>
              <a href="#series-title">Traffic</a>
              <a href="#models-title">Model usage</a>
              <a href="#tenants-title">Tenant usage</a>
              <a href="#endpoints-title">Top endpoints</a>
              <a href="#logs-title">Request logs</a>
              <a href="#problems-title">Problematic requests</a>
            </nav>
            {traffic && !traffic.hasData && (
              <p className="empty-note">
                No data in this range.{" "}
                {(logs?.recentLogs ?? []).length > 0
                  ? "Recent events below sit outside the chart range."
                  : "No processed minutes or events are stored yet."}{" "}
                After a fresh start, raw events take about 2 minutes and the first
                one-minute metrics about 3–4 minutes to appear (Spark startup + 2-minute
                event-time watermark).
              </p>
            )}
            <StatsGrid
              totals={traffic?.totals}
              errorRate={errorRate}
              errorRateNote={errorRateNote}
            />
            <TrafficPanel
              series={series}
              hasData={traffic?.hasData ?? false}
              rangeStart={rangeStart}
              metric={metric}
              onMetricChange={setMetric}
            />
            <ModelsPanel
              rows={models?.models}
              coverage={models?.modelsCoverage}
              sortKey={modelSortKey}
              sortDir={modelSortDir}
              onSort={pickSort}
            />
            <TenantsPanel
              rows={tenants?.tenants}
              sortKey={tenantSortKey}
              sortDir={tenantSortDir}
              onSort={pickTenantSort}
            />
            <EndpointsPanel
              endpointWindows={endpoints?.endpointWindows}
              selection={endpointSelection}
              onSelect={setEndpointSelectionStable}
              asOf={endpoints?.asOf ?? Date.now()}
            />
            <LogsPanel
              recentLogs={logs?.recentLogs}
              errorsOnly={errorsOnly}
              onFilter={setErrorsFilter}
            />
            <ProblemsPanel
              rows={problems?.problematicLogs}
              threshold={problems?.slowThresholdMs ?? SLOW_FALLBACK_MS}
            />
          </>
        )}
        <BackToTop />
      </main>
    </>
  );
}
