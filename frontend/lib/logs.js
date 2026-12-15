import { getDb, COLLECTIONS } from "./mongodb";

// Indexes chosen from the actual query patterns observed in the stored data:
// keyset pagination on timestamp+_id, status/latency/model/endpoint filters.
// tenantId+timestamp already exists from the Scala pipeline and is reused.
const INDEXES = [
  { name: "explorer_ts_id", key: { timestamp: -1, _id: -1 } },
  { name: "explorer_status_ts", key: { statusCode: 1, timestamp: -1, _id: -1 } },
  { name: "explorer_latency_ts", key: { latencyMs: -1, timestamp: -1, _id: -1 } },
  { name: "explorer_model_ts", key: { model: 1, timestamp: -1, _id: -1 } },
  { name: "explorer_endpoint_ts", key: { endpoint: 1, timestamp: -1, _id: -1 } },
];

let indexPromise = null;
async function ensureIndexes(db) {
  if (!indexPromise) {
    indexPromise = (async () => {
      const col = db.collection(COLLECTIONS.raw);
      const existing = new Set((await col.indexes()).map((i) => i.name));
      for (const spec of INDEXES) {
        if (!existing.has(spec.name)) await col.createIndex(spec.key, { name: spec.name });
      }
    })().catch((e) => { indexPromise = null; throw e; });
  }
  return indexPromise;
}

export function parseCursor(cursor) {
  if (!cursor || typeof cursor !== "string") return null;
  const [ts, id] = cursor.split("|");
  const timestamp = Number(ts);
  if (!Number.isFinite(timestamp) || !id) return null;
  return { timestamp, id };
}

export function makeCursor(row) {
  return `${row.timestamp}|${row._id}`;
}

export function classify(row, slowThresholdMs) {
  const kinds = [];
  // 2xx (including 201/204) is success; only 4xx/5xx are errors.
  if (row.statusCode != null && row.statusCode >= 400) kinds.push("error");
  if (row.latencyMs != null && row.latencyMs >= slowThresholdMs) kinds.push("slow");
  if (row.is_possible_duplicate) kinds.push("duplicate");
  return kinds.length ? kinds : ["normal"];
}

const PRESETS_MS = {
  "15m": 15 * 60_000,
  "1h": 60 * 60_000,
  "24h": 24 * 60 * 60_000,
  "7d": 7 * 24 * 60 * 60_000,
  "30d": 30 * 24 * 60 * 60_000,
};

export async function searchLogs(params) {
  const db = await getDb();
  await ensureIndexes(db);
  const col = db.collection(COLLECTIONS.raw);
  const limit = Math.min(100, Math.max(1, Number(params.limit) || 25));
  const slowThresholdMs = Math.max(1, Number(params.slow) || 5000);
  const preset = String(params.preset || "1h");
  const filter = {};

  const now = Date.now();
  if (params.requestId) {
    // Stored _id is the requestId (verified against the collection).
    filter._id = String(params.requestId);
  } else {
    if (PRESETS_MS[preset]) filter.timestamp = { $gte: now - PRESETS_MS[preset] };
    else if (params.from || params.to) {
      filter.timestamp = {};
      if (params.from) filter.timestamp.$gte = Number(params.from);
      if (params.to) filter.timestamp.$lte = Number(params.to);
    }
    if (params.status && params.status !== "all") {
      if (/^(2|3|4|5)xx$/.test(params.status)) {
        const digit = Number(params.status[0]);
        filter.statusCode = { $gte: digit * 100, $lt: (digit + 1) * 100 };
      } else if (/^[1-5]\d\d$/.test(params.status)) {
        filter.statusCode = Number(params.status);
      }
    }
    const issue = String(params.issue || "all");
    if (issue === "error") filter.statusCode = { ...(filter.statusCode || {}), $gte: 400 };
    else if (issue === "slow") filter.latencyMs = { $gte: slowThresholdMs };
    else if (issue === "duplicate") filter.is_possible_duplicate = true;
    else if (issue === "normal") {
      filter.statusCode = { $lt: 400 };
      filter.latencyMs = { $lt: slowThresholdMs };
      filter.is_possible_duplicate = false;
    }
    if (params.tenant) filter.tenantId = String(params.tenant);
    if (params.model) filter.model = String(params.model);
    if (params.endpoint) filter.endpoint = String(params.endpoint);
    if (params.q) {
      const escaped = String(params.q).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      const rx = new RegExp(escaped, "i");
      filter.$or = [
        { endpoint: rx }, { model: rx }, { tenantId: rx }, { clientId: rx },
      ];
    }
    const cursor = parseCursor(params.cursor);
    if (cursor) {
      const op = params.dir === "newer" ? "$gt" : "$lt";
      filter.$and = [
        { $or: [{ timestamp: { [op]: cursor.timestamp } }, { timestamp: cursor.timestamp, _id: { [op]: cursor.id } }] },
      ];
    }
  }

  const sortDir = params.dir === "newer" ? 1 : -1;
  const started = Date.now();
  const docs = await col.find(filter, {
    projection: {
      _id: 1, requestId: 1, timestamp: 1, tenantId: 1, clientId: 1,
      endpoint: 1, model: 1, statusCode: 1, latencyMs: 1,
      inputTokens: 1, outputTokens: 1, estimated_cost_usd: 1,
      is_possible_duplicate: 1,
    },
  }).sort({ timestamp: sortDir, _id: sortDir }).limit(limit + 1).toArray();
  const hasMore = docs.length > limit;
  const page = hasMore ? docs.slice(0, limit) : docs;
  const logs = page.map((row) => ({
    ...row,
    requestId: row.requestId ?? row._id,
    kinds: classify(row, slowThresholdMs),
  }));
  const estimated = await col.estimatedDocumentCount();
  return {
    logs,
    hasMore,
    nextCursor: logs.length ? makeCursor(logs[logs.length - 1]) : null,
    newerCursor: logs.length ? makeCursor(logs[0]) : null,
    range: logs.length ? { from: logs[logs.length - 1].timestamp, to: logs[0].timestamp } : null,
    returned: logs.length,
    limit,
    slowThresholdMs,
    estimatedStored: estimated,
    tookMs: Date.now() - started,
  };
}
