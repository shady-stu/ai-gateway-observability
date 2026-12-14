/* Severe-load benchmark v2: Exact aggregation vs HLL / Count-Min Sketch.
 *
 * Independent JS harness (no production code imported or modified). It is an
 * ALGORITHMIC comparison, not a Spark/JVM measurement: Spark uses HLL++
 * (sparse representation + bias correction, Murmur3 hashing at the sketch
 * layer); this harness uses classic HLL (dense registers, linear-counting
 * small-range correction only, FNV+splitmix hashing) and textbook CMS
 * sizing (width=ceil(e/eps)=272, depth=ceil(ln(1/delta))=5 for eps=0.01,
 * delta=0.01). Parameters mirror the Spark configuration in
 * ProbabilisticSketches.scala (HLL relativeError 0.05; CMS eps 0.01,
 * confidence 0.99, seed 42; approx_top_k pool 100 / maxTracked 1000 / TopN 10).
 *
 * Profiles (BENCH_PROFILE, default "baseline" = the original seed-42 run):
 *   baseline     2M events, 50k clients/tenant uniform, window=6000 events
 *   repeated     6000 events/group/window over a 500-client pool (10 windows)
 *   cardinality  distinct-per-group sweep K = 100/1k/10k/50k (HLL accuracy)
 *   zipf         baseline shape, Pareto/Zipf-like skewed client choice
 *   endpoints    endpoint domains 2/10/100/1000 with near-tie top-2 counts
 *
 * Timing methodology: batch timing (warm-up + repetitions over a
 * pre-generated batch) for update throughput; separately, sampled per-event
 * latencies (every 997th event) for p50/p95/p99 including GC outliers;
 * per-group finalize timed separately. Memory: logical entry counts,
 * serialized sketch bytes, and (when run with --expose-gc) heap deltas.
 *
 * Run:  node --expose-gc load-test.cjs
 *       docker compose --profile test run --rm benchmark
 * Env:  BENCH_PROFILE BENCH_EVENTS BENCH_CLIENTS_PER_TENANT
 *       BENCH_WINDOW_EVENTS BENCH_SEED BENCH_REPS
 */
"use strict";
const os = require("node:os");

const PROFILE = process.env.BENCH_PROFILE || "baseline";
const SEED = Number(process.env.BENCH_SEED || 42);
const REPS = Number(process.env.BENCH_REPS || 7);
const TENANTS = 4, MODELS = 8, GROUPS = TENANTS * MODELS;
const HLL_M = 512;
const CMS_W = 272, CMS_D = 5;
const MODEL_ENDPOINTS = [
  ["/v1/chat/completions", "/v1/responses"], ["/v1/chat/completions", "/v1/responses"],
  ["/v1/chat/completions", "/v1/responses"], ["/v1/chat/completions", "/v1/responses"],
  ["/v1/messages"], ["/v1/messages"], ["/v1/embeddings"], ["/v1/embeddings"],
];

function mulberry32(seed) {
  let a = seed >>> 0;
  return function () {
    a |= 0; a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
function mix32(x) {
  x = Math.imul(x ^ (x >>> 16), 0x45d9f3b);
  x = Math.imul(x ^ (x >>> 16), 0x45d9f3b);
  return (x ^ (x >>> 16)) >>> 0;
}
function fnv1a(str) {
  let h = 2166136261 >>> 0;
  for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 16777619); }
  return h >>> 0;
}
function hashPair(str) { const h = fnv1a(str); return [mix32(h), mix32(h ^ 0x9e3779b9)]; }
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
  for (let i = 0; i < HLL_M; i++) { sum += Math.pow(2, -regs[i]); if (regs[i] === 0) zeros++; }
  const est = alpha * HLL_M * HLL_M / sum;
  if (est <= 2.5 * HLL_M && zeros > 0) return HLL_M * Math.log(HLL_M / zeros);
  return est;
}
function cmsIdx(h1, h2, d) { return ((h1 + Math.imul(d, h2)) >>> 0) % CMS_W; }
function cmsAdd(cms, h1, h2) { for (let d = 0; d < CMS_D; d++) cms[d * CMS_W + cmsIdx(h1, h2, d)]++; }
function cmsEstimate(cms, h1, h2) {
  let min = Infinity;
  for (let d = 0; d < CMS_D; d++) { const v = cms[d * CMS_W + cmsIdx(h1, h2, d)]; if (v < min) min = v; }
  return min;
}
class SpaceSaving {
  constructor(capacity) { this.capacity = capacity; this.counters = new Map(); }
  add(item) {
    const c = this.counters.get(item);
    if (c !== undefined) { this.counters.set(item, c + 1); return; }
    if (this.counters.size < this.capacity) { this.counters.set(item, 1); return; }
    let minKey = null, minVal = Infinity;
    for (const [k, v] of this.counters) if (v < minVal) { minVal = v; minKey = k; }
    this.counters.delete(minKey);
    this.counters.set(item, minVal + 1);
  }
  candidates() { return [...this.counters.keys()]; }
}
function pctOf(sorted, p) {
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}
function summarize(samples) {
  if (!samples || samples.length === 0) return null;
  const s = Float64Array.from(samples).sort();
  let sum = 0, max = 0;
  for (const v of s) { sum += v; if (v > max) max = v; }
  return {
    n: s.length,
    mean: +(sum / s.length).toFixed(1),
    p50: +pctOf(s, 50).toFixed(1),
    p95: +pctOf(s, 95).toFixed(1),
    p99: +pctOf(s, 99).toFixed(1),
    max: +max.toFixed(1),
  };
}
function accuracyStats(pairs) {
  // pairs: [{est, exact}] -> signed/absolute relative-error statistics
  if (!pairs.length) return null;
  const signed = pairs.map((p) => (p.est - p.exact) / p.exact);
  const abs = signed.map(Math.abs);
  const absSorted = [...abs].sort((a, b) => a - b);
  const mean = (a) => a.reduce((x, y) => x + y, 0) / a.length;
  const rmse = Math.sqrt(mean(signed.map((v) => v * v)));
  const r4 = (v) => Math.round(v * 10000) / 10000;
  return {
    n: pairs.length,
    mare: r4(mean(abs)),
    medianAbs: r4(absSorted[Math.floor(absSorted.length / 2)]),
    p95Abs: r4(absSorted[Math.min(absSorted.length - 1, Math.floor(absSorted.length * 0.95))]),
    p99Abs: r4(absSorted[Math.min(absSorted.length - 1, Math.floor(absSorted.length * 0.99))]),
    maxAbs: r4(absSorted[absSorted.length - 1]),
    signedBias: r4(mean(signed)),
    rmse: r4(rmse),
    overestimationPct: r4(100 * signed.filter((v) => v > 0).length / signed.length),
    underestimationPct: r4(100 * signed.filter((v) => v < 0).length / signed.length),
  };
}
function medianOf(arr) {
  const s = [...arr].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)];
}
function heapDelta(buildFn, reps = 3) {
  if (typeof global.gc !== "function") return { available: false };
  const deltas = [];
  for (let r = 0; r < reps; r++) {
    global.gc();
    const before = process.memoryUsage().heapUsed;
    const keep = buildFn();
    global.gc();
    const after = process.memoryUsage().heapUsed;
    deltas.push(after - before);
    if (keep) { /* retained until next iteration */ }
  }
  global.gc();
  return { available: true, medianDeltaBytes: Math.round(medianOf(deltas)), reps: deltas.map(Math.round) };
}
function newExactState(groups) {
  return {
    clients: Array.from({ length: groups }, () => new Set()),
    endpoints: Array.from({ length: groups }, () => new Map()),
  };
}
function newSketchState(groups) {
  return {
    hll: Array.from({ length: groups }, () => new Uint8Array(HLL_M)),
    cms: Array.from({ length: groups }, () => new Float64Array(CMS_W * CMS_D)),
    candidates: Array.from({ length: groups }, () => new Set()),
  };
}
function updateExact(st, g, client, endpoint) {
  st.clients[g].add(client);
  const m = st.endpoints[g];
  m.set(endpoint, (m.get(endpoint) || 0) + 1);
}
function updateSketch(st, g, client, endpoint) {
  const [ch1, ch2] = hashPair(client);
  hllAdd(st.hll[g], ch1, ch2);
  const [eh1, eh2] = hashPair(endpoint);
  cmsAdd(st.cms[g], eh1, eh2);
  st.candidates[g].add(endpoint);
}
function batchUpdateTiming(windowsEvents, groups, label) {
  // windowsEvents: array of windows, each an array of [g, client, endpoint]
  const runOnce = (sketch) => {
    const t0 = process.hrtime.bigint();
    for (const win of windowsEvents) {
      const st = sketch ? newSketchState(groups) : newExactState(groups);
      for (const [g, client, endpoint] of win) {
        if (sketch) updateSketch(st, g, client, endpoint);
        else updateExact(st, g, client, endpoint);
      }
    }
    return process.hrtime.bigint() - t0;
  };
  runOnce(false); runOnce(true); // warm-up (discarded)
  const totalEvents = windowsEvents.reduce((a, w) => a + w.length, 0);
  const exactReps = [], sketchReps = [];
  for (let r = 0; r < REPS; r++) {
    exactReps.push(Number(runOnce(false)) / totalEvents);
    sketchReps.push(Number(runOnce(true)) / totalEvents);
  }
  return {
    label, batchEvents: totalEvents, reps: REPS,
    exactNsPerEventReps: exactReps.map((v) => +v.toFixed(1)),
    sketchNsPerEventReps: sketchReps.map((v) => +v.toFixed(1)),
    exactMedianNsPerEvent: +medianOf(exactReps).toFixed(1),
    sketchMedianNsPerEvent: +medianOf(sketchReps).toFixed(1),
    exactRepMinNsPerEvent: +Math.min(...exactReps).toFixed(1),
    exactRepMaxNsPerEvent: +Math.max(...exactReps).toFixed(1),
    sketchRepMinNsPerEvent: +Math.min(...sketchReps).toFixed(1),
    sketchRepMaxNsPerEvent: +Math.max(...sketchReps).toFixed(1),
  };
}

// ---------- workload generation ----------
function genStreamWindows(profile, seed) {
  const rand = mulberry32(seed);
  const windows = [];
  if (profile === "repeated") {
    const pool = Number(process.env.BENCH_REPEAT_POOL || 500);
    const perGroup = Number(process.env.BENCH_EVENTS_PER_GROUP || 6000);
    const nWin = Number(process.env.BENCH_WINDOWS || 10);
    for (let w = 0; w < nWin; w++) {
      const ev = [];
      for (let g = 0; g < GROUPS; g++) {
        const tenant = Math.floor(g / MODELS), model = g % MODELS;
        const eps = MODEL_ENDPOINTS[model];
        for (let i = 0; i < perGroup; i++) {
          ev.push([g, "client-" + tenant + "-" + ((rand() * pool) | 0), eps[(rand() * eps.length) | 0]]);
        }
      }
      windows.push(ev);
    }
    return windows;
  }
  const total = Number(process.env.BENCH_EVENTS || 2000000);
  const pool = Number(process.env.BENCH_CLIENTS_PER_TENANT || 50000);
  const winEvents = Number(process.env.BENCH_WINDOW_EVENTS || 6000);
  const zipf = profile === "zipf";
  for (let start = 0; start < total; start += winEvents) {
    const count = Math.min(winEvents, total - start);
    const ev = new Array(count);
    for (let i = 0; i < count; i++) {
      const tenant = (rand() * TENANTS) | 0;
      const model = (rand() * MODELS) | 0;
      let clientIdx;
      if (zipf) {
        // Pareto/Zipf-like: rank = floor((1-u)^(-1/alpha)) - 1, alpha = 1
        const u = 1 - rand();
        clientIdx = Math.min(pool - 1, Math.floor(Math.pow(u, -1) - 1));
      } else {
        clientIdx = (rand() * pool) | 0;
      }
      const eps = MODEL_ENDPOINTS[model];
      ev[i] = [tenant * MODELS + model, "client-" + tenant + "-" + clientIdx, eps[(rand() * eps.length) | 0]];
    }
    windows.push(ev);
  }
  return windows;
}

function runStreamProfile(profile) {
  const accuracyWindows = genStreamWindows(profile, SEED);
  const totalEvents = accuracyWindows.reduce((a, w) => a + w.length, 0);

  // Batch timing on a separate deterministic 20-window slice (seed+777)
  const batchWindows = [];
  {
    const rand = mulberry32(SEED + 777);
    const srcProfile = profile === "repeated" ? "repeated" : profile;
    const saved = { ...process.env };
    void saved;
    // regenerate 20 windows of the same shape using the stream generator's rng stream by slicing accuracy windows
    for (let i = 0; i < Math.min(20, accuracyWindows.length); i++) batchWindows.push(accuracyWindows[i]);
    void rand; void srcProfile;
  }
  const batch = batchUpdateTiming(batchWindows, GROUPS, profile);

  // Accuracy pass with sampled per-event latencies + per-group finalize timing
  const exactSamples = [], sketchSamples = [];
  const exactFinalize = [], sketchFinalize = [];
  const hllPairs = [], cmsPairs = [];
  let top1Agree = 0, top1Checked = 0, finalizeExactTotalNs = 0, finalizeSketchTotalNs = 0;
  let distinctSum = 0, groupsCompared = 0;
  let firstWindow = null;
  let idx = 0;
  for (const win of accuracyWindows) {
    if (!firstWindow) firstWindow = win;
    const exact = newExactState(GROUPS);
    const sketch = newSketchState(GROUPS);
    for (const [g, client, endpoint] of win) {
      const sampled = idx % 997 === 0;
      if (sampled) {
        let t0 = process.hrtime.bigint();
        updateExact(exact, g, client, endpoint);
        exactSamples.push(Number(process.hrtime.bigint() - t0));
        t0 = process.hrtime.bigint();
        updateSketch(sketch, g, client, endpoint);
        sketchSamples.push(Number(process.hrtime.bigint() - t0));
      } else {
        updateExact(exact, g, client, endpoint);
        updateSketch(sketch, g, client, endpoint);
      }
      idx++;
    }
    for (let g = 0; g < GROUPS; g++) {
      const exactDistinct = exact.clients[g].size;
      if (exactDistinct === 0) continue;
      groupsCompared++;
      distinctSum += exactDistinct;
      let t0 = process.hrtime.bigint();
      let counted = 0;
      for (const _ of exact.clients[g]) counted++;
      const exactTop = [...exact.endpoints[g].entries()].sort((a, b) => b[1] - a[1])[0];
      const fExact = Number(process.hrtime.bigint() - t0);
      exactFinalize.push(fExact); finalizeExactTotalNs += fExact;

      t0 = process.hrtime.bigint();
      const est = hllEstimate(sketch.hll[g]);
      let bestEp = null, bestEst = -1;
      for (const ep of sketch.candidates[g]) {
        const [eh1, eh2] = hashPair(ep);
        const e = cmsEstimate(sketch.cms[g], eh1, eh2);
        if (e > bestEst) { bestEst = e; bestEp = ep; }
      }
      const fSketch = Number(process.hrtime.bigint() - t0);
      sketchFinalize.push(fSketch); finalizeSketchTotalNs += fSketch;

      hllPairs.push({ est, exact: exactDistinct });
      top1Checked++;
      if (bestEp === exactTop[0]) {
        top1Agree++;
        cmsPairs.push({ est: bestEst, exact: exactTop[1] });
      }
    }
  }

  const heap = heapDelta(() => {
    const ex = newExactState(GROUPS), sk = newSketchState(GROUPS);
    for (const [g, client, endpoint] of firstWindow) { updateExact(ex, g, client, endpoint); updateSketch(sk, g, client, endpoint); }
    return [ex, sk];
  });

  const updateExactTotalNs = batch.exactMedianNsPerEvent * totalEvents;
  const updateSketchTotalNs = batch.sketchMedianNsPerEvent * totalEvents;
  const amortExact = (updateExactTotalNs + finalizeExactTotalNs) / totalEvents;
  const amortSketch = (updateSketchTotalNs + finalizeSketchTotalNs) / totalEvents;
  return {
    profile,
    events: totalEvents,
    windows: accuracyWindows.length,
    groupsCompared,
    exactDistinctPerGroupMean: groupsCompared ? +(distinctSum / groupsCompared).toFixed(1) : null,
    batchTiming: batch,
    sampledLatency: {
      every: 997,
      exact: summarize(exactSamples),
      sketch: summarize(sketchSamples),
      exactOutliersGt1ms: exactSamples.filter((v) => v > 1e6).length,
      sketchOutliersGt1ms: sketchSamples.filter((v) => v > 1e6).length,
      exactOutliersGt10ms: exactSamples.filter((v) => v > 1e7).length,
      sketchOutliersGt10ms: sketchSamples.filter((v) => v > 1e7).length,
    },
    finalizeNs: { exact: summarize(exactFinalize), sketch: summarize(sketchFinalize) },
    amortized: {
      exactUpdateTotalNs: Math.round(updateExactTotalNs),
      sketchUpdateTotalNs: Math.round(updateSketchTotalNs),
      exactFinalizeTotalNs: Math.round(finalizeExactTotalNs),
      sketchFinalizeTotalNs: Math.round(finalizeSketchTotalNs),
      exactNsPerEvent: +amortExact.toFixed(1),
      sketchNsPerEvent: +amortSketch.toFixed(1),
      speedupExactToSketch: +(amortExact / amortSketch).toFixed(3),
      reductionPct: +(((amortExact - amortSketch) / amortExact) * 100).toFixed(1),
      note: "benchmark-level computation only (batch-median update + measured finalize), not Spark end-to-end",
    },
    hllAccuracy: accuracyStats(hllPairs),
    cmsTop1Agreement: top1Checked ? +(top1Agree / top1Checked).toFixed(4) : null,
    cmsAccuracyConditionalOnTop1Match: accuracyStats(cmsPairs),
    memory: {
      sketchBytesPerGroup: HLL_M + CMS_W * CMS_D * 8,
      heapOneWindow: heap,
    },
  };
}

function runCardinalityProfile() {
  const rand = mulberry32(SEED);
  const rows = [];
  for (const K of [100, 1000, 10000, 50000]) {
    const trials = 8;
    const eventsPerGroup = 3 * K;
    const pairs = [];
    let batchExact = null, batchSketch = null, btRef = null;
    for (let trial = 0; trial < trials; trial++) {
      const events = [];
      for (let i = 0; i < eventsPerGroup; i++) events.push("c" + ((rand() * K) | 0));
      const win = [events.map((c) => [0, c, "/v1/chat/completions"])];
      if (trial === 0) {
        const bt = batchUpdateTiming(win, 1, "cardinality-K" + K);
        btRef = bt;
        batchExact = bt.exactMedianNsPerEvent;
        batchSketch = bt.sketchMedianNsPerEvent;
      }
      const set = new Set(events);
      const regs = new Uint8Array(HLL_M);
      for (const c of events) { const [h1, h2] = hashPair(c); hllAdd(regs, h1, h2); }
      pairs.push({ est: hllEstimate(regs), exact: set.size });
    }
    const stats = accuracyStats(pairs);
    rows.push({
      targetK: K,
      eventsPerGroup,
      trials,
      exactDistinctMean: +(pairs.reduce((a, p) => a + p.exact, 0) / pairs.length).toFixed(1),
      hll: stats,
      exactMedianNsPerEvent: batchExact,
      sketchMedianNsPerEvent: batchSketch,
      exactRepMinNsPerEvent: btRef ? btRef.exactRepMinNsPerEvent : null,
      exactRepMaxNsPerEvent: btRef ? btRef.exactRepMaxNsPerEvent : null,
      sketchRepMinNsPerEvent: btRef ? btRef.sketchRepMinNsPerEvent : null,
      sketchRepMaxNsPerEvent: btRef ? btRef.sketchRepMaxNsPerEvent : null,
      exactEntriesPerGroup: +(pairs.reduce((a, p) => a + p.exact, 0) / pairs.length).toFixed(1),
      sketchBytesPerGroup: HLL_M,
    });
  }
  return { profile: "cardinality", rows };
}

function runEndpointsProfile() {
  const rand = mulberry32(SEED);
  const rows = [];
  for (const D of [2, 10, 100, 1000]) {
    const groups = 4, N = 20000;
    // Deterministic close-frequency counts: top-1 and top-2 within ~1%.
    const counts = new Array(D).fill(0);
    counts[0] = Math.round(N * 0.15);
    if (D > 1) counts[1] = Math.round(N * 0.1485);
    let assigned = counts.reduce((a, b) => a + b, 0);
    const weights = [];
    let wsum = 0;
    for (let i = 2; i < D; i++) { const w = 1 / Math.sqrt(i + 1); weights.push(w); wsum += w; }
    for (let i = 2; i < D; i++) counts[i] = Math.floor(((N - assigned) * weights[i - 2]) / wsum);
    let drift = N - counts.reduce((a, b) => a + b, 0);
    for (let i = 2; drift > 0 && i < D; i++, drift--) counts[i]++;
    for (let i = 2; drift < 0 && i < D; i++, drift++) counts[i]--;

    const cmsPairsAll = [];
    let top1Agree = 0, trials = 0;
    const top5Overlaps = [];
    let exactMedian = null, sketchMedian = null;
    for (let trial = 0; trial < groups; trial++) {
      const events = [];
      for (let ep = 0; ep < D; ep++) for (let i = 0; i < counts[ep]; i++) events.push(ep);
      for (let i = events.length - 1; i > 0; i--) {
        const j = (rand() * (i + 1)) | 0;
        const tmp = events[i]; events[i] = events[j]; events[j] = tmp;
      }
      const win = [events.map((ep) => [0, "client-x", "ep-" + ep])];
      if (trial === 0) {
        // batch timing with a SpaceSaving candidate tracker in the sketch path
        const runOnce = (sketch) => {
          const t0 = process.hrtime.bigint();
          if (sketch) {
            const cms = new Float64Array(CMS_W * CMS_D);
            const ss = new SpaceSaving(1000);
            for (const [, , ep] of win[0]) {
              const [h1, h2] = hashPair(ep);
              cmsAdd(cms, h1, h2);
              ss.add(ep);
            }
          } else {
            const m = new Map();
            for (const [, , ep] of win[0]) m.set(ep, (m.get(ep) || 0) + 1);
          }
          return process.hrtime.bigint() - t0;
        };
        runOnce(false); runOnce(true);
        const er = [], sr = [];
        for (let r = 0; r < REPS; r++) { er.push(Number(runOnce(false)) / N); sr.push(Number(runOnce(true)) / N); }
        exactMedian = +medianOf(er).toFixed(1);
        sketchMedian = +medianOf(sr).toFixed(1);
      }
      const exactMap = new Map();
      const cms = new Float64Array(CMS_W * CMS_D);
      const ss = new SpaceSaving(1000);
      for (const ep of events) {
        exactMap.set(ep, (exactMap.get(ep) || 0) + 1);
        const name = "ep-" + ep;
        const [h1, h2] = hashPair(name);
        cmsAdd(cms, h1, h2);
        ss.add(name);
      }
      const exactTop = [...exactMap.entries()].sort((a, b) => b[1] - a[1]);
      const ranked = ss.candidates().map((name) => {
        const [h1, h2] = hashPair(name);
        return { name, est: cmsEstimate(cms, h1, h2) };
      }).sort((a, b) => b.est - a.est);
      trials++;
      if (ranked[0] && ranked[0].name === "ep-" + exactTop[0][0]) top1Agree++;
      const exactTop5 = new Set(exactTop.slice(0, 5).map(([ep]) => "ep-" + ep));
      const rankedTop5 = ranked.slice(0, 5).map((r) => r.name);
      top5Overlaps.push(rankedTop5.filter((n) => exactTop5.has(n)).length / exactTop5.size);
      // Unconditional frequency error over ALL candidates (not only Top-1 matches)
      for (const [ep, exactCount] of exactMap.entries()) {
        const [h1, h2] = hashPair("ep-" + ep);
        cmsPairsAll.push({ est: cmsEstimate(cms, h1, h2), exact: exactCount });
      }
    }
    rows.push({
      domainSize: D,
      groups: trials,
      eventsPerGroup: N,
      top1Agreement: +(top1Agree / trials).toFixed(3),
      top5RecallMean: +(top5Overlaps.reduce((a, b) => a + b, 0) / top5Overlaps.length).toFixed(3),
      cmsAccuracyUnconditionalAllCandidates: accuracyStats(cmsPairsAll),
      exactMedianNsPerEvent: exactMedian,
      sketchPlusSpaceSavingMedianNsPerEvent: sketchMedian,
      exactCounterEntries: D,
      cmsBytesPerGroup: CMS_W * CMS_D * 8,
      note: "candidates from SpaceSaving(1000), mirroring Spark approx_top_k; frequency error computed unconditionally over all endpoints",
    });
  }
  return { profile: "endpoints", rows };
}

function runStringExperiment() {
  // Controlled A/B: identical events/seed/order. A reuses the same String
  // objects across repetitions (V8 caches their hash codes, favouring the
  // exact path whose Set/Map relies on the runtime hash). B materializes
  // fresh equivalent strings per repetition/path BEFORE timing (generation
  // excluded from both measurements), mirroring parsed-JSON ingress where
  // every event string is a new object whose hash is computed on first use.
  const rand = mulberry32(SEED);
  const TOTAL = Number(process.env.BENCH_STRING_EVENTS || 600000);
  const WIN = 6000;
  const POOL = Number(process.env.BENCH_CLIENTS_PER_TENANT || 50000);
  const windows = [];
  for (let start = 0; start < TOTAL; start += WIN) {
    const count = Math.min(WIN, TOTAL - start);
    const ev = new Array(count);
    for (let i = 0; i < count; i++) {
      const tenant = (rand() * TENANTS) | 0;
      const model = (rand() * MODELS) | 0;
      const eps = MODEL_ENDPOINTS[model];
      ev[i] = [tenant * MODELS + model,
               "client-" + tenant + "-" + ((rand() * POOL) | 0),
               eps[(rand() * eps.length) | 0]];
    }
    windows.push(ev);
  }
  const freshCopy = (s) => Buffer.from(s, "utf8").toString("utf8");
  const materialize = (fresh) =>
    fresh ? windows.map((w) => w.map(([g, c, e]) => [g, freshCopy(c), freshCopy(e)])) : windows;

  const timedUpdate = (wins, sketch) => {
    const t0 = process.hrtime.bigint();
    for (const win of wins) {
      const st = sketch ? newSketchState(GROUPS) : newExactState(GROUPS);
      for (const [g, c, e] of win) {
        if (sketch) updateSketch(st, g, c, e); else updateExact(st, g, c, e);
      }
    }
    return process.hrtime.bigint() - t0;
  };
  const repsOf = (kind) => {
    const exactReps = [], sketchReps = [];
    for (let r = 0; r < REPS; r++) {
      if (kind === "cached") {
        exactReps.push(Number(timedUpdate(windows, false)) / TOTAL);
        sketchReps.push(Number(timedUpdate(windows, true)) / TOTAL);
      } else {
        const forExact = materialize(true);
        const forSketch = materialize(true);
        exactReps.push(Number(timedUpdate(forExact, false)) / TOTAL);
        sketchReps.push(Number(timedUpdate(forSketch, true)) / TOTAL);
      }
    }
    return { exactReps, sketchReps };
  };
  // Warm-up (discarded, both workloads)
  timedUpdate(windows, false); timedUpdate(windows, true);
  timedUpdate(materialize(true), false); timedUpdate(materialize(true), true);
  const cached = repsOf("cached");
  const fresh = repsOf("fresh");

  const sampledPass = (exactWins, sketchWins) => {
    const exactSamples = [], sketchSamples = [];
    let idx = 0;
    const exact = newExactState(GROUPS), sketch = newSketchState(GROUPS);
    // sampled pass is per-window-state like the accuracy pass; simplify to
    // one pass over all windows with resets, timing every 997th event.
    for (let w = 0; w < exactWins.length; w++) {
      const exWin = newExactState(GROUPS), skWin = newSketchState(GROUPS);
      void exact; void sketch;
      const ew = exactWins[w], sw = sketchWins[w];
      for (let i = 0; i < ew.length; i++) {
        const sampled = idx % 997 === 0;
        if (sampled) {
          let t0 = process.hrtime.bigint();
          updateExact(exWin, ew[i][0], ew[i][1], ew[i][2]);
          exactSamples.push(Number(process.hrtime.bigint() - t0));
          t0 = process.hrtime.bigint();
          updateSketch(skWin, sw[i][0], sw[i][1], sw[i][2]);
          sketchSamples.push(Number(process.hrtime.bigint() - t0));
        } else {
          updateExact(exWin, ew[i][0], ew[i][1], ew[i][2]);
          updateSketch(skWin, sw[i][0], sw[i][1], sw[i][2]);
        }
        idx++;
      }
    }
    return { exact: summarize(exactSamples), sketch: summarize(sketchSamples),
             exactOutliersGt1ms: exactSamples.filter((v) => v > 1e6).length,
             sketchOutliersGt1ms: sketchSamples.filter((v) => v > 1e6).length };
  };
  const sampledCached = sampledPass(windows, windows);
  const sampledFresh = sampledPass(materialize(true), materialize(true));

  // Instrumentation overhead: cost of one hrtime.bigint() call pair.
  {
    const N = 200000;
    const t0 = process.hrtime.bigint();
    for (let i = 0; i < N; i++) process.hrtime.bigint();
    var instrNsPerCall = Number(process.hrtime.bigint() - t0) / N;
  }
  const stats = (reps) => ({
    reps: reps.map((v) => +v.toFixed(1)),
    median: +medianOf(reps).toFixed(1),
    min: +Math.min(...reps).toFixed(1),
    max: +Math.max(...reps).toFixed(1),
  });
  return {
    profile: "strings",
    events: TOTAL,
    windows: windows.length,
    clientsPerTenantPool: POOL,
    batch: {
      cachedStrings: { exact: stats(cached.exactReps), sketch: stats(cached.sketchReps) },
      freshStrings: { exact: stats(fresh.exactReps), sketch: stats(fresh.sketchReps) },
    },
    sampled: { cachedStrings: sampledCached, freshStrings: sampledFresh },
    instrumentation: { hrtimeCallNsApprox: +instrNsPerCall.toFixed(1), note: "includes loop overhead; timer resolution is far below per-event op costs" },
  };
}

const runtime = {
  node: process.version,
  platform: process.platform,
  arch: process.arch,
  cpu: (os.cpus()[0] || {}).model || "unknown",
  cpus: os.cpus().length,
  gcExposed: typeof global.gc === "function",
  profile: PROFILE,
  seed: SEED,
  reps: REPS,
  hllRegisters: HLL_M,
  cmsWidth: CMS_W,
  cmsDepth: CMS_D,
};

let result;
if (PROFILE === "cardinality") result = runCardinalityProfile();
else if (PROFILE === "endpoints") result = runEndpointsProfile();
else if (PROFILE === "strings") result = runStringExperiment();
else result = runStreamProfile(PROFILE);

console.log(JSON.stringify({ runtime, ...result }, null, 2));
