import { getDb, COLLECTIONS } from "./mongodb";

// Server-only read queries against the same Atlas database the Spark
// pipeline writes. No writes happen here.

function num(v) {
  const n = typeof v === "number" ? v : Number(v ?? 0);
  return Number.isFinite(n) ? n : 0;
}

export async function getLandingStats() {
  const db = await getDb();
  const totals = await db
    .collection(COLLECTIONS.metrics)
    .aggregate([
      {
        $group: {
          _id: null,
          requests: { $sum: "$total_requests" },
          tokens: { $sum: "$total_tokens" },
          cost: { $sum: "$total_cost" },
          since: { $min: "$window_start" },
          latestStart: { $max: "$window_start" },
          latestEnd: { $max: "$window_end" },
        },
      },
    ])
    .toArray();
  const modelRows = await db
    .collection(COLLECTIONS.metrics)
    .aggregate([{ $group: { _id: "$model" } }])
    .toArray();
  const row = totals[0];
  const models = modelRows.filter((entry) => typeof entry._id === "string").length;
  return {
    // hasData separates "pipeline stored nothing yet" from real zeroes, so
    // the landing page never calls an empty database "live".
    hasData: Boolean(row),
    requests: row ? num(row.requests) : null,
    tokens: row ? num(row.tokens) : null,
    cost: row ? num(row.cost) : null,
    models,
    since: row?.since ?? null,
    latestWindow: row ? { start: row.latestStart, end: row.latestEnd } : null,
  };
}

export async function getDashboardData() {
  const db = await getDb();
  const now = new Date();
  const minuteMs = 60_000;
  const end = new Date(Math.floor(now.getTime() / minuteMs) * minuteMs);
  const start = new Date(end.getTime() - 60 * minuteMs);
  const since24h = new Date(end.getTime() - 24 * 60 * minuteMs);
  const metrics = db.collection(COLLECTIONS.metrics);

  const costRows = { $sum: { $cond: [{ $isNumber: "$total_cost" }, 1, 0] } };
  const [minutes, models, tenants60, latest, endpointWindows, recentLogs] = await Promise.all([
    metrics.aggregate([
      { $match: { window_start: { $gte: start, $lt: end } } },
      { $group: {
        _id: "$window_start",
        requests: { $sum: "$total_requests" },
        tokens: { $sum: "$total_tokens" },
        errors: { $sum: { $add: ["$client_error_requests", "$server_error_requests"] } },
        cost: { $sum: "$total_cost" }, costRows, rows: { $sum: 1 },
      } },
    ]).toArray(),
    metrics.aggregate([
      { $match: { window_start: { $gte: since24h, $lt: end } } },
      { $group: {
        _id: "$model",
        requests: { $sum: "$total_requests" },
        tokens: { $sum: "$total_tokens" },
        cost: { $sum: "$total_cost" }, costRows, rows: { $sum: 1 },
        errors: { $sum: { $add: ["$client_error_requests", "$server_error_requests"] } },
        // Request-weighted average latency across per-minute averages.
        latencyWeighted: { $sum: { $multiply: ["$avg_latency_ms", "$total_requests"] } },
        maxLatency: { $max: "$max_latency_ms" },
        firstWindow: { $min: "$window_start" }, lastWindow: { $max: "$window_start" },
      } },
    ]).toArray(),
    // Same 60-minute scope as the stat cards/chart, grouped by tenant so the
    // per-tenant totals reconcile with the global last-hour numbers.
    metrics.aggregate([
      { $match: { window_start: { $gte: start, $lt: end }, tenant_id: { $type: "string" } } },
      { $group: {
        _id: "$tenant_id",
        requests: { $sum: "$total_requests" },
        tokens: { $sum: "$total_tokens" },
        cost: { $sum: "$total_cost" }, costRows, rows: { $sum: 1 },
        errors: { $sum: { $add: ["$client_error_requests", "$server_error_requests"] } },
        latencyWeighted: { $sum: { $multiply: ["$avg_latency_ms", "$total_requests"] } },
        maxLatency: { $max: "$max_latency_ms" },
      } },
    ]).toArray(),
    metrics.findOne({ window_start: { $type: "date" } }, {
      sort: { window_start: -1 }, projection: { _id: 0, window_start: 1, window_end: 1 },
    }),
    // Keep one unmerged Spark CMS ranking per tenant/model, regardless of chart range.
    metrics.aggregate([
      { $match: { tenant_id: { $type: "string" }, model: { $type: "string" }, window_start: { $type: "date" }, "top_endpoints.0": { $exists: true } } },
      { $sort: { tenant_id: 1, model: 1, window_start: -1 } },
      { $group: {
        _id: { tenant: "$tenant_id", model: "$model" },
        latest: { $first: { start: "$window_start", end: "$window_end", endpoints: "$top_endpoints", uniqueClients: "$estimated_unique_clients" } },
      } },
      { $sort: { "latest.start": -1, "_id.tenant": 1, "_id.model": 1 } },
    ]).toArray(),
    db
    .collection(COLLECTIONS.raw)
    .find(
      {},
      {
        projection: {
          _id: 1,
          timestamp: 1,
          tenantId: 1,
          clientId: 1,
          endpoint: 1,
          model: 1,
          inputTokens: 1,
          outputTokens: 1,
          latencyMs: 1,
          statusCode: 1,
          estimated_cost_usd: 1,
        },
      }
    )
    .sort({ timestamp: -1 })
    .limit(15)
    .toArray(),
  ]);

  const byMinute = new Map(minutes.map((m) => [m._id.getTime(), m]));
  const series = Array.from({ length: 60 }, (_, i) => {
    const time = start.getTime() + i * minuteMs;
    const m = byMinute.get(time);
    return {
      label: new Date(time).toISOString().slice(11, 16),
      requests: m ? num(m.requests) : null,
      errors: m ? num(m.errors) : null,
      cost: m && m.costRows === m.rows ? num(m.cost) : null,
    };
  });
  const requests = minutes.reduce((sum, m) => sum + num(m.requests), 0);
  const errors = minutes.reduce((sum, m) => sum + num(m.errors), 0);

  const modelWindows = models
    .map((entry) => entry.firstWindow?.getTime?.() ?? null)
    .filter((value) => value != null);
  const modelLastWindows = models
    .map((entry) => entry.lastWindow?.getTime?.() ?? null)
    .filter((value) => value != null);
  return {
    hasData: minutes.length > 0,
    // Chart range bounds, so the UI can state actual coverage ("since …
    // UTC", "N of 60 minutes") instead of only the requested window.
    range: { start, end },
    modelsCoverage: modelWindows.length ? {
      since: new Date(Math.min(...modelWindows)),
      until: new Date(Math.max(...modelLastWindows)),
    } : null,
    latestWindow: latest ? { start: latest.window_start, end: latest.window_end } : null,
    totals: minutes.length ? {
      requests,
      tokens: minutes.reduce((sum, m) => sum + num(m.tokens), 0),
      cost: minutes.every((m) => m.costRows === m.rows)
        ? minutes.reduce((sum, m) => sum + num(m.cost), 0) : null,
      errorRate: requests > 0 ? errors / requests : null,
    } : null,
    series,
    models: models.map((m) => {
      const requests = num(m.requests);
      const errors = num(m.errors);
      return {
        model: m._id,
        requests,
        tokens: num(m.tokens),
        cost: m.costRows === m.rows ? num(m.cost) : null,
        errors,
        errorRate: requests > 0 ? errors / requests : null,
        avgLatency: requests > 0 && m.latencyWeighted != null ? num(m.latencyWeighted) / requests : null,
        maxLatency: m.maxLatency == null ? null : num(m.maxLatency),
      };
    }),
    tenants: tenants60.map((t) => {
      const requests = num(t.requests);
      const errors = num(t.errors);
      return {
        tenant: t._id,
        requests,
        tokens: num(t.tokens),
        cost: t.costRows === t.rows ? num(t.cost) : null,
        errors,
        errorRate: requests > 0 ? errors / requests : null,
        avgLatency: requests > 0 && t.latencyWeighted != null ? num(t.latencyWeighted) / requests : null,
        maxLatency: t.maxLatency == null ? null : num(t.maxLatency),
      };
    }),
    endpointWindows: endpointWindows.map(({ _id, latest }) => ({
      ..._id,
      start: latest.start,
      end: latest.end,
      // HLL++ estimate from this same latest window only. It is a per-window
      // estimate for this tenant/model and must never be summed across rows.
      uniqueClients: latest.uniqueClients == null ? null : num(latest.uniqueClients),
      endpoints: latest.endpoints.map((row) => ({
        endpoint: row.endpoint, rank: num(row.rank), requests: num(row.estimated_requests),
      })).sort((a, b) => a.rank - b.rank),
    })),
    recentLogs,
    ...(await getProblematicLogs(db)),
  };
}

// Section-scoped reads for event-driven dashboard updates. Each section runs
// only its own aggregation(s) and returns the same document shapes as
// getDashboardData, so a change stream event can refresh only what changed.
// A successful 200 tops out around 4.2s in the generator; 5xx can reach 8s.
// 5s therefore separates genuinely slow requests from normal traffic without
// inventing an error message field (none exists in raw_request_logs).
export const SLOW_LATENCY_MS = 5000;
const PROBLEM_LIMIT = 50;

export async function getProblematicLogs(db, limit = PROBLEM_LIMIT) {
  const rows = await db.collection(COLLECTIONS.raw)
    .find({
      $or: [
        { statusCode: { $exists: true, $ne: 200 } },
        { latencyMs: { $gte: SLOW_LATENCY_MS } },
        { is_possible_duplicate: true },
      ],
    }, {
      projection: {
        _id: 1, requestId: 1, timestamp: 1, tenantId: 1, clientId: 1,
        endpoint: 1, model: 1, inputTokens: 1, outputTokens: 1,
        latencyMs: 1, statusCode: 1, estimated_cost_usd: 1,
        is_possible_duplicate: 1,
      },
    })
    .sort({ timestamp: -1 })
    .limit(limit)
    .toArray();
  return { problematicLogs: rows, slowThresholdMs: SLOW_LATENCY_MS };
}

export async function getDashboardSections(sections) {
  const wanted = new Set(Array.isArray(sections) ? sections : []);
  if (wanted.size === 0) return {};
  const db = await getDb();
  const now = new Date();
  const minuteMs = 60_000;
  const end = new Date(Math.floor(now.getTime() / minuteMs) * minuteMs);
  const start = new Date(end.getTime() - 60 * minuteMs);
  const since24h = new Date(end.getTime() - 24 * 60 * minuteMs);
  const metrics = db.collection(COLLECTIONS.metrics);
  const costRows = { $sum: { $cond: [{ $isNumber: "$total_cost" }, 1, 0] } };

  const needsAnalytics =
    wanted.has("traffic") || wanted.has("models") ||
    wanted.has("tenants") || wanted.has("endpoints");
  const result = {};

  if (needsAnalytics) {
    const jobs = [];
    if (wanted.has("traffic")) {
      jobs.push(["traffic", metrics.aggregate([
        { $match: { window_start: { $gte: start, $lt: end } } },
        { $group: {
          _id: "$window_start",
          requests: { $sum: "$total_requests" },
          tokens: { $sum: "$total_tokens" },
          errors: { $sum: { $add: ["$client_error_requests", "$server_error_requests"] } },
          cost: { $sum: "$total_cost" }, costRows, rows: { $sum: 1 },
        } },
      ]).toArray()]);
      jobs.push(["latest", metrics.findOne({ window_start: { $type: "date" } }, {
        sort: { window_start: -1 }, projection: { _id: 0, window_start: 1, window_end: 1 },
      })]);
    }
    if (wanted.has("models")) {
      jobs.push(["models", metrics.aggregate([
        { $match: { window_start: { $gte: since24h, $lt: end } } },
        { $group: {
          _id: "$model",
          requests: { $sum: "$total_requests" },
          tokens: { $sum: "$total_tokens" },
          cost: { $sum: "$total_cost" }, costRows, rows: { $sum: 1 },
          errors: { $sum: { $add: ["$client_error_requests", "$server_error_requests"] } },
          latencyWeighted: { $sum: { $multiply: ["$avg_latency_ms", "$total_requests"] } },
          maxLatency: { $max: "$max_latency_ms" },
          firstWindow: { $min: "$window_start" }, lastWindow: { $max: "$window_start" },
        } },
      ]).toArray()]);
    }
    if (wanted.has("tenants")) {
      jobs.push(["tenants", metrics.aggregate([
        { $match: { window_start: { $gte: start, $lt: end }, tenant_id: { $type: "string" } } },
        { $group: {
          _id: "$tenant_id",
          requests: { $sum: "$total_requests" },
          tokens: { $sum: "$total_tokens" },
          cost: { $sum: "$total_cost" }, costRows, rows: { $sum: 1 },
          errors: { $sum: { $add: ["$client_error_requests", "$server_error_requests"] } },
          latencyWeighted: { $sum: { $multiply: ["$avg_latency_ms", "$total_requests"] } },
          maxLatency: { $max: "$max_latency_ms" },
        } },
      ]).toArray()]);
    }
    if (wanted.has("endpoints")) {
      jobs.push(["endpoints", metrics.aggregate([
        { $match: { tenant_id: { $type: "string" }, model: { $type: "string" }, window_start: { $type: "date" }, "top_endpoints.0": { $exists: true } } },
        { $sort: { tenant_id: 1, model: 1, window_start: -1 } },
        { $group: {
          _id: { tenant: "$tenant_id", model: "$model" },
          latest: { $first: { start: "$window_start", end: "$window_end", endpoints: "$top_endpoints", uniqueClients: "$estimated_unique_clients" } },
        } },
        { $sort: { "latest.start": -1, "_id.tenant": 1, "_id.model": 1 } },
      ]).toArray()]);
    }
    const rows = await Promise.all(jobs.map(([, promise]) => promise));
    const raw = Object.fromEntries(jobs.map(([key], i) => [key, rows[i]]));

    if (wanted.has("traffic")) {
      const minutes = raw.traffic;
      const byMinute = new Map(minutes.map((m) => [m._id.getTime(), m]));
      const series = Array.from({ length: 60 }, (_, i) => {
        const time = start.getTime() + i * minuteMs;
        const m = byMinute.get(time);
        return {
          label: new Date(time).toISOString().slice(11, 16),
          requests: m ? num(m.requests) : null,
          errors: m ? num(m.errors) : null,
          cost: m && m.costRows === m.rows ? num(m.cost) : null,
        };
      });
      const requests = minutes.reduce((sum, m) => sum + num(m.requests), 0);
      const errors = minutes.reduce((sum, m) => sum + num(m.errors), 0);
      const latest = raw.latest;
      result.hasData = minutes.length > 0;
      result.range = { start, end };
      result.latestWindow = latest ? { start: latest.window_start, end: latest.window_end } : null;
      result.totals = minutes.length ? {
        requests,
        tokens: minutes.reduce((sum, m) => sum + num(m.tokens), 0),
        cost: minutes.every((m) => m.costRows === m.rows)
          ? minutes.reduce((sum, m) => sum + num(m.cost), 0) : null,
        errorRate: requests > 0 ? errors / requests : null,
      } : null;
      result.series = series;
    }
    if (wanted.has("models")) {
      const models = raw.models;
      const first = models.map((e) => e.firstWindow?.getTime?.() ?? null).filter((v) => v != null);
      const last = models.map((e) => e.lastWindow?.getTime?.() ?? null).filter((v) => v != null);
      result.modelsCoverage = first.length ? {
        since: new Date(Math.min(...first)), until: new Date(Math.max(...last)),
      } : null;
      result.models = models.map((m) => {
        const requests = num(m.requests);
        const errors = num(m.errors);
        return {
          model: m._id, requests, tokens: num(m.tokens),
          cost: m.costRows === m.rows ? num(m.cost) : null,
          errors, errorRate: requests > 0 ? errors / requests : null,
          avgLatency: requests > 0 && m.latencyWeighted != null ? num(m.latencyWeighted) / requests : null,
          maxLatency: m.maxLatency == null ? null : num(m.maxLatency),
        };
      });
    }
    if (wanted.has("tenants")) {
      result.tenants = raw.tenants.map((t) => {
        const requests = num(t.requests);
        const errors = num(t.errors);
        return {
          tenant: t._id, requests, tokens: num(t.tokens),
          cost: t.costRows === t.rows ? num(t.cost) : null,
          errors, errorRate: requests > 0 ? errors / requests : null,
          avgLatency: requests > 0 && t.latencyWeighted != null ? num(t.latencyWeighted) / requests : null,
          maxLatency: t.maxLatency == null ? null : num(t.maxLatency),
        };
      });
    }
    if (wanted.has("endpoints")) {
      result.endpointWindows = raw.endpoints.map(({ _id, latest }) => ({
        ..._id,
        start: latest.start,
        end: latest.end,
        uniqueClients: latest.uniqueClients == null ? null : num(latest.uniqueClients),
        endpoints: latest.endpoints.map((row) => ({
          endpoint: row.endpoint, rank: num(row.rank), requests: num(row.estimated_requests),
        })).sort((a, b) => a.rank - b.rank),
      }));
    }
  }

  if (wanted.has("problems")) {
    Object.assign(result, await getProblematicLogs(db));
  }

  if (wanted.has("logs")) {
    result.recentLogs = await db.collection(COLLECTIONS.raw)
      .find({}, {
        projection: {
          _id: 1, timestamp: 1, tenantId: 1, clientId: 1, endpoint: 1, model: 1,
          inputTokens: 1, outputTokens: 1, latencyMs: 1, statusCode: 1, estimated_cost_usd: 1,
        },
      })
      .sort({ timestamp: -1 }).limit(15).toArray();
  }
  return result;
}
