/* Read-only sketch evaluation: stored HLL++/CMS estimates vs exact recomputation.
 *
 * Usage (from this frontend/ folder, after `npm ci`):
 *   START_ISO=2026-12-14T17:40:00Z node scripts/evaluate-sketches.cjs
 *
 * Env: MONGODB_URI (or MONGO_URI), MONGODB_DB (default ai_gateway),
 *      START_ISO (optional; only windows starting at/after this time).
 * Raw logs are deduplicated by the sink (_id = requestId), so exact counts
 * recomputed from raw_request_logs match Stream B's deduplicated population,
 * except for windows whose raw slice is incomplete (reported as matched n).
 */
const { MongoClient } = require("mongodb");

function stats(arr) {
  if (!arr.length) return null;
  const s = [...arr].sort((a, b) => a - b);
  const sum = s.reduce((a, b) => a + b, 0);
  return {
    n: s.length,
    mean: sum / s.length,
    p50: s[Math.floor(s.length * 0.5)],
    p95: s[Math.min(s.length - 1, Math.floor(s.length * 0.95))],
    max: s[s.length - 1],
    min: s[0],
  };
}
const round4 = (o) =>
  o == null ? null : Object.fromEntries(
    Object.entries(o).map(([k, v]) => [k, typeof v === "number" ? Math.round(v * 10000) / 10000 : v]));

(async () => {
  const uri = process.env.MONGODB_URI || process.env.MONGO_URI || process.env["﻿MONGODB_URI"];
  if (!uri) throw new Error("MONGODB_URI (or MONGO_URI) is not set");
  const startIso = process.env.START_ISO || null;
  const startMs = startIso ? Date.parse(startIso) : null;
  const startWindowMs = startMs != null ? Math.floor(startMs / 60000) * 60000 : null;

  const client = new MongoClient(uri, { serverSelectionTimeoutMS: 20000 });
  await client.connect();
  const db = client.db(process.env.MONGODB_DB || "ai_gateway");
  const metricsCol = db.collection("minute_usage_metrics");
  const rawCol = db.collection("raw_request_logs");

  const mFilter = startWindowMs != null ? { window_start: { $gte: new Date(startWindowMs) } } : {};
  const metrics = await metricsCol.find(mFilter, {
    projection: {
      _id: 0, window_start: 1, tenant_id: 1, model: 1, total_requests: 1,
      estimated_unique_clients: 1, endpoint_item_count: 1, top_endpoints: 1, cms_endpoint_bytes: 1,
    },
  }).toArray();
  const cmsSizes = metrics.map((m) => (m.cms_endpoint_bytes ? m.cms_endpoint_bytes.length() : 0)).filter((n) => n > 0);

  const scanStart = Date.now();
  const groups = new Map();
  const rawFilter = startMs != null ? { timestamp: { $gte: startMs } } : {};
  let scanned = 0;
  const cursor = rawCol.find(rawFilter, {
    projection: { _id: 1, timestamp: 1, tenantId: 1, clientId: 1, endpoint: 1, model: 1 },
  });
  for await (const r of cursor) {
    scanned++;
    const ts = Number(r.timestamp);
    if (!Number.isFinite(ts)) continue;
    const key = `${Math.floor(ts / 60000) * 60000}|${r.tenantId}|${r.model}`;
    let g = groups.get(key);
    if (!g) { g = { clients: new Set(), endpoints: new Map(), total: 0 }; groups.set(key, g); }
    g.clients.add(r.clientId);
    g.endpoints.set(r.endpoint, (g.endpoints.get(r.endpoint) || 0) + 1);
    g.total++;
  }
  const scanMs = Date.now() - scanStart;

  const hllErrs = [], hllBias = [], cmsErrs = [], distinctCounts = [], distinctEndpoints = [], clientChars = [];
  let matched = 0, topChecked = 0, topMatch = 0;
  for (const m of metrics) {
    const g = groups.get(`${new Date(m.window_start).getTime()}|${m.tenant_id}|${m.model}`);
    if (!g) continue;
    matched++;
    distinctCounts.push(g.clients.size);
    distinctEndpoints.push(g.endpoints.size);
    clientChars.push([...g.clients].reduce((a, c) => a + String(c).length, 0));
    const est = Number(m.estimated_unique_clients);
    if (Number.isFinite(est) && g.clients.size > 0) {
      hllErrs.push(Math.abs(est - g.clients.size) / g.clients.size);
      hllBias.push((est - g.clients.size) / g.clients.size);
    }
    const top = (m.top_endpoints || [])[0];
    if (top) {
      topChecked++;
      const exactTop = [...g.endpoints.entries()].sort((a, b) => b[1] - a[1])[0];
      if (exactTop && exactTop[0] === top.endpoint) {
        topMatch++;
        const exactCount = g.endpoints.get(top.endpoint) || 0;
        if (exactCount > 0) cmsErrs.push(Math.abs(Number(top.estimated_requests) - exactCount) / exactCount);
      }
    }
  }

  const result = {
    measuredAtUtc: new Date().toISOString(),
    startIso,
    metricsDocs: metrics.length,
    rawScanned: scanned,
    exactScanMs: scanMs,
    matchedGroups: matched,
    hllAbsRelErr: round4(stats(hllErrs)),
    hllBias: round4(stats(hllBias)),
    exactDistinctClientsPerGroup: stats(distinctCounts),
    distinctEndpointsPerGroup: stats(distinctEndpoints),
    exactClientIdCharsPerGroup: stats(clientChars),
    cmsTop1MatchRate: topChecked ? topMatch / topChecked : null,
    cmsAbsRelErr: round4(stats(cmsErrs)),
    cmsSerializedBytesPerGroup: stats(cmsSizes),
  };
  console.log(JSON.stringify(result, null, 2));
  await client.close();
})().catch((e) => { console.error("EVALUATE FAILED:", e.message); process.exitCode = 1; });
