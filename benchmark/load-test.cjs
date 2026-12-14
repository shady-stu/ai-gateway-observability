/* Severe-load benchmark: exact aggregation vs HLL++ / Count-Min Sketch.
 *
 * Standalone harness (no project code is modified or imported). It replays
 * the same synthetic event distribution as the pipeline generator at much
 * larger cardinality, and measures per-event update time, per-window
 * finalize time (p50/p95/p99), accuracy vs exact, and state memory.
 *
 * NOTE: the HLL/CMS here are independent JS implementations used for a
 * relative comparison; Spark's own measured behaviour is reported in
 * FINAL_REPORT.md section 4 (HLL mean abs. error 2.34% at ~111 distinct
 * clients/group; CMS serialized size 11,276 bytes/group).
 *
 * Env knobs: BENCH_EVENTS, BENCH_CLIENTS_PER_TENANT, BENCH_WINDOW_EVENTS, BENCH_SEED
 * Run:  node load-test.cjs        (or: docker compose --profile test run --rm benchmark)
 */
"use strict";

const EVENTS = Number(process.env.BENCH_EVENTS || 2000000);
const CLIENTS_PER_TENANT = Number(process.env.BENCH_CLIENTS_PER_TENANT || 50000);
const WINDOW_EVENTS = Number(process.env.BENCH_WINDOW_EVENTS || 6000);
const SEED = Number(process.env.BENCH_SEED || 42);
const TENANTS = 4, MODELS = 8, GROUPS = TENANTS * MODELS;
const MODEL_ENDPOINTS = [
  ["/v1/chat/completions", "/v1/responses"], ["/v1/chat/completions", "/v1/responses"],
  ["/v1/chat/completions", "/v1/responses"], ["/v1/chat/completions", "/v1/responses"],
  ["/v1/messages"], ["/v1/messages"], ["/v1/embeddings"], ["/v1/embeddings"],
];
const HLL_M = 512;                       // registers -> sigma ~= 1.04/sqrt(512) ~= 4.6%
const CMS_W = 272, CMS_D = 5;            // ceil(e/0.01)=272, ceil(ln(1/0.01))=5 (Spark config)

// Deterministic PRNG (mulberry32)
function mulberry32(seed) {
  let a = seed >>> 0;
  return function () {
    a |= 0; a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
const rand = mulberry32(SEED);

// 32-bit avalanche mixer (splitmix32 finalizer) for hash quality
function mix32(x) {
  x = Math.imul(x ^ (x >>> 16), 0x45d9f3b);
  x = Math.imul(x ^ (x >>> 16), 0x45d9f3b);
  return (x ^ (x >>> 16)) >>> 0;
}
function fnv1a(str) {
  let h = 2166136261 >>> 0;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}
function hash64Pair(str) {
  const h = fnv1a(str);
  return [mix32(h), mix32(h ^ 0x9e3779b9)];
}
function hllAdd(regs, h1, h2) {
  const idx = h1 % HLL_M;
  const rest = ((h2 << 9) | (h1 >>> 9)) >>> 0;
  let rho = Math.clz32(rest) + 1;
  if (rho > 32) rho = 32;
  if (rho > regs[idx]) regs[idx] = rho;
}
function hllEstimate(regs) {
  const alpha = 0.7213 / (1 + 1.079 / HLL_M);
  let sum = 0, zeros = 0;
  for (let i = 0; i < HLL_M; i++) {
    sum += Math.pow(2, -regs[i]);
    if (regs[i] === 0) zeros++;
  }
  const est = alpha * HLL_M * HLL_M / sum;
  if (est <= 2.5 * HLL_M && zeros > 0) return HLL_M * Math.log(HLL_M / zeros);
  return est;
}
function cmsAdd(cms, h1, h2) {
  for (let d = 0; d < CMS_D; d++) {
    const idx = ((h1 + Math.imul(d, h2)) >>> 0) % CMS_W;
    cms[d * CMS_W + idx]++;
  }
}
function cmsEstimate(cms, h1, h2) {
  let min = Infinity;
  for (let d = 0; d < CMS_D; d++) {
    const idx = ((h1 + Math.imul(d, h2)) >>> 0) % CMS_W;
    const v = cms[d * CMS_W + idx];
    if (v < min) min = v;
  }
  return min;
}
function pct(samples, p) {
  if (!samples.length) return null;
  const s = Float64Array.from(samples).sort();
  const idx = Math.min(s.length - 1, Math.max(0, Math.ceil((p / 100) * s.length) - 1));
  return s[idx];
}
function summarize(samples) {
  if (!samples.length) return null;
  let sum = 0, max = 0;
  for (const v of samples) { sum += v; if (v > max) max = v; }
  return {
    n: samples.length,
    mean: +(sum / samples.length).toFixed(1),
    p50: +pct(samples, 50).toFixed(1),
    p95: +pct(samples, 95).toFixed(1),
    p99: +pct(samples, 99).toFixed(1),
    max: +max.toFixed(1),
  };
}
const relErrStats = (arr) => summarize(arr.map((v) => v * 100)); // as % (1 decimal of ns helper reused)

const exactUpdate = new Float64Array(EVENTS);
const sketchUpdate = new Float64Array(EVENTS);
const exactFinalize = [];
const sketchFinalize = [];
const hllErrs = [], cmsErrs = [];
let exactEntriesAvgSum = 0, exactCharsAvgSum = 0, windows = 0, groupsSeen = 0, top1Agree = 0, groupsCompared = 0;

let ei = 0;
for (let start = 0; start < EVENTS; start += WINDOW_EVENTS) {
  const end = Math.min(EVENTS, start + WINDOW_EVENTS);
  const exactClients = Array.from({ length: GROUPS }, () => new Set());
  const exactEndpoints = Array.from({ length: GROUPS }, () => new Map());
  const hllRegs = Array.from({ length: GROUPS }, () => new Uint8Array(HLL_M));
  const cmsTables = Array.from({ length: GROUPS }, () => new Float64Array(CMS_W * CMS_D));
  const candidates = Array.from({ length: GROUPS }, () => new Set());

  for (let i = start; i < end; i++) {
    const tenant = (rand() * TENANTS) | 0;
    const model = (rand() * MODELS) | 0;
    const g = tenant * MODELS + model;
    const client = "client-" + tenant + "-" + ((rand() * CLIENTS_PER_TENANT) | 0);
    const eps = MODEL_ENDPOINTS[model];
    const endpoint = eps[(rand() * eps.length) | 0];

    let t0 = process.hrtime.bigint();
    exactClients[g].add(client);
    const em = exactEndpoints[g];
    em.set(endpoint, (em.get(endpoint) || 0) + 1);
    exactUpdate[ei] = Number(process.hrtime.bigint() - t0);

    const [ch1, ch2] = hash64Pair(client);
    const [eh1, eh2] = hash64Pair(endpoint);
    t0 = process.hrtime.bigint();
    hllAdd(hllRegs[g], ch1, ch2);
    cmsAdd(cmsTables[g], eh1, eh2);
    candidates[g].add(endpoint);
    sketchUpdate[ei] = Number(process.hrtime.bigint() - t0);
    ei++;
  }

  windows++;
  for (let g = 0; g < GROUPS; g++) {
    const exactDistinct = exactClients[g].size;
    if (exactDistinct === 0) continue;
    groupsSeen++;
    exactEntriesAvgSum += exactDistinct;
    let chars = 0;
    for (const c of exactClients[g]) chars += c.length;
    exactCharsAvgSum += chars;

    let t0 = process.hrtime.bigint();
    let counted = 0;
    for (const _ of exactClients[g]) counted++;
    const exactTop = [...exactEndpoints[g].entries()].sort((a, b) => b[1] - a[1])[0];
    exactFinalize.push(Number(process.hrtime.bigint() - t0));

    t0 = process.hrtime.bigint();
    const est = hllEstimate(hllRegs[g]);
    let bestEp = null, bestEst = -1;
    for (const ep of candidates[g]) {
      const [eh1, eh2] = hash64Pair(ep);
      const e = cmsEstimate(cmsTables[g], eh1, eh2);
      if (e > bestEst) { bestEst = e; bestEp = ep; }
    }
    sketchFinalize.push(Number(process.hrtime.bigint() - t0));

    groupsCompared++;
    hllErrs.push(Math.abs(est - exactDistinct) / exactDistinct);
    if (bestEp === exactTop[0]) {
      top1Agree++;
      cmsErrs.push(Math.abs(bestEst - exactTop[1]) / exactTop[1]);
    }
  }
}

const sketchBytesPerGroup = HLL_M + CMS_W * CMS_D * 8;
const result = {
  events: EVENTS,
  clientsPerTenant: CLIENTS_PER_TENANT,
  windows,
  groupsCompared,
  exactDistinctPerGroupMean: +(exactEntriesAvgSum / groupsSeen).toFixed(1),
  exactUpdateNs: summarize(exactUpdate),
  sketchUpdateNs: summarize(sketchUpdate),
  exactFinalizeNs: summarize(exactFinalize),
  sketchFinalizeNs: summarize(sketchFinalize),
  hllAbsRelErrPct: relErrStats(hllErrs),
  cmsTop1AgreementPct: +(100 * top1Agree / groupsCompared).toFixed(2),
  cmsAbsRelErrPct: relErrStats(cmsErrs),
  sketchBytesPerGroup,
  exactCharsPerGroupMean: +(exactCharsAvgSum / groupsSeen).toFixed(0),
};
console.log(JSON.stringify(result, null, 2));
