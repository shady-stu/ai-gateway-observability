# Benchmark Audit & Results — Exact Aggregation vs Probabilistic Sketches

## Executive summary

This document audits and upgrades the standalone benchmark in `benchmark/load-test.cjs`. The audit found that the original per-event `process.hrtime.bigint()` timing materially distorted nanosecond-scale costs, CMS accuracy was reported only where Top-1 already matched, memory units were not comparable, and the amortized cost used a hardcoded average group size. After fixing the methodology, the conclusions are more nuanced than "sketches are faster":

- **Accuracy (validated):** HLL error at realistic cardinality is mean ≈2.3–2.7% (p95 ≈6%) in both this harness and the real Spark pipeline, consistent with the configured 5% relative-error target (RSE, not mean absolute error — see §5).
- **CPU (reversed vs the first run):** with batch timing, exact updates are *cheaper* per event than sketch updates in JS under both controlled string workloads (cached strings: 103.3 vs 215.5 ns/event median; fresh strings: 196.1 vs 297.6 — §6.1). The sketch advantage is **bounded memory**, not CPU, at these scales. (JS classic HLL in this harness; Spark's estimator is HLL++ — §5.)
- **CMS endpoint domains:** for 2–100 known endpoints, exact counters are exact, faster, and smaller. At 1,000 endpoints, CMS Top-1 ranking still agrees with exact, but frequency estimates for low-count tail items are massively overestimated (mean +170%). CMS is justified only for heavy-hitter estimation over large/unknown domains — not for this gateway's known four-endpoint domain (§5.3).
- **Memory:** sketch state is fixed (HLL 512 B/group; CMS 10,880 B/group theoretical, 11,276 B/group measured serialized in Spark). Exact state grows with distinct count (47,502 entries/group at K=50,000 vs 512 B HLL). Heap-delta measurement in this harness was inconclusive (see §7) and no heap-savings claim is made from it.

**Hybrid recommendation (validated direction):** exact counters for request/error counts and financial cost (already exact in the pipeline); Spark HLL++ for unique clients (classic HLL in this JS harness); exact counters for small known endpoint domains; CMS + `approx_top_k` candidates only when the endpoint domain is large or unknown, trusting only heavy-hitter estimates.

## 1. Audit of the previous benchmark (issues found before changes)

| # | Area | Finding |
|---|---|---|
| A | Logic equivalence | JS HLL was classic HLL (dense registers + linear counting), **not** HLL++ sparse/bias-corrected as in Spark's `approx_count_distinct`. Baseline JS ranking used an exact candidate set (all seen endpoints), unlike Spark's `approx_top_k` candidates. |
| B | HLL parameters | JS used 512 registers (σ≈4.6%) vs Spark `relativeError=0.05` (`ProbabilisticSketches.scala`); comparable target, different estimator. |
| C | CMS equivalence | Width 272/depth 5 = textbook sizing for ε=0.01, δ=0.01, matching Spark's configured ε/δ, but hash functions differ (JS: FNV+splitmix double hashing; Spark: Murmur3-based). Serialized Spark size measured separately (11,276 B/group ≈ 1,360 counters×8 B + overhead). |
| D | Timing reliability | Per-event `hrtime.bigint()` around ~100–900 ns operations quantizes values (observed multiples of 100 ns) and adds overhead comparable to the measured work. |
| E | Instrumentation/GC | GC pauses appeared only as unexplained millisecond maxima inside means; no warm-up, no repetitions, no outlier accounting. |
| F | Memory units | Exact was reported in characters of ID text; sketch in bytes — not comparable. No heap measurement existed. |
| G | CMS accuracy selection bias | Frequency error was computed **only on groups where CMS Top-1 already matched**, hiding tail-item overestimation. Amortized cost also divided by a hardcoded ≈187 events/group. |

All are addressed below without modifying production code. The original seed-42 baseline workload is preserved as the `baseline` profile.

## 2. Experimental setup

- Harness: `benchmark/load-test.cjs` (Node, stdlib only; independent JS implementations — see §9 for Spark differences).
- Runtime (recorded runs): Node v22.24.0 container (`node:22-alpine`), linux/x64, AMD Ryzen 3 3200G, 4 CPUs, `--expose-gc` enabled. Windows-host cross-check run: Node v24.22.0, same CPU.
- Seed: 42 (deterministic; repeated docker runs reproduced accuracy/memory figures exactly).
- Timing: batch timing = 1 warm-up + 7 repetitions (`BENCH_REPS`, default 7) over a pre-generated batch (120,000 events for stream profiles), reporting **median ns/event across reps with min–max dispersion**; sampled latency = every 997th event timed individually (separate from batch throughput); finalize timed per group. GC outliers (>1 ms, >10 ms) counted in samples, never removed. With 7 reps and a live stack sharing the CPU, dispersion is wide (baseline exact reps span 132–337 ns/event) — medians are indicative; no statistical-significance claim is made.
- Accuracy definitions: signed relative error = (est − exact)/exact; MARE = mean absolute relative error; RMSE over signed errors; bias = mean signed error. RSE (theoretical σ) is **not** MARE: for a normal estimator, E|error| ≈ σ·√(2/π) ≈ 0.8σ.
- Reproduce:
  ```bash
  docker compose --profile test run --rm benchmark                              # baseline
  docker compose --profile test run --rm -e BENCH_PROFILE=repeated benchmark
  docker compose --profile test run --rm -e BENCH_PROFILE=zipf benchmark
  docker compose --profile test run --rm -e BENCH_PROFILE=cardinality benchmark
  docker compose --profile test run --rm -e BENCH_PROFILE=endpoints benchmark
  node --expose-gc benchmark/load-test.cjs                                     # local, baseline
  ```

## 3. Workload profiles

| Profile | Shape | Purpose |
|---|---|---|
| `baseline` | 2,000,000 events, 50,000 clients/tenant uniform, 6,000 events/window, GPT models on 2 endpoints | Historical comparability (seed 42) |
| `repeated` | 6,000 events/group × 32 groups × 10 windows, pool of 500 clients/tenant | Repeated IDs: exact-set saturation (500 distinct/group) |
| `cardinality` | Per-group distinct sweep K = 100 / 1,000 / 10,000 / 50,000 (8 trials each, events = 3K/group) | HLL accuracy/memory vs per-group cardinality |
| `zipf` | Baseline shape, Pareto/Zipf-like client choice (α=1) | Skew effect on error and cost |
| `endpoints` | Endpoint domains 2 / 10 / 100 / 1,000; 20,000 events/group; Top-1/Top-2 counts within ~1%; candidates from SpaceSaving(1000), mirroring Spark `approx_top_k` | CMS ranking/frequency accuracy incl. near-ties |
| `strings` | 600,000 baseline-shaped events run twice: identical String objects reused (cached) vs freshly materialized equivalent strings per rep/path (fresh, generation excluded from timing) | Resolve batch-vs-sampled timing discrepancy (§6.1) |

## 4. Historical baseline (pre-audit run, preserved for comparability)

Recorded before the methodology upgrade (per-event `hrtime` timing; superseded for timing, accuracy/memory unchanged): exact update mean 894 ns (p50 500, p95 1,000, p99 4,000), sketch update mean 216 ns (p50 100, p95 300, p99 500); exact finalize mean 4.19 µs vs sketch 13.95 µs; HLL mean abs. error 2.7%; CMS Top-1 agreement 100%, conditional frequency error 0%; sketch 11,392 B/group vs exact 2,573 ID-characters/group. The batch-timing correction (§6) reverses the update-cost conclusion; accuracy conclusions stand.

## 5. Accuracy results

### 5.1 HLL unique-client estimation (absolute relative error)

| Profile | Groups | Exact distinct/group (mean) | MARE | Median | p95 | p99 | Max | Bias (signed) | RMSE | Over / Under % |
|---|---|---|---|---|---|---|---|---|---|---|
| baseline | 10,688 | 186.8 | 2.68% | 2.30% | 6.57% | 8.62% | 13.01% | +0.19% | 3.35% | 52.3 / 47.7 |
| repeated | 320 | 500.0 | 2.38% | 2.71% | 2.71% | 2.71% | 2.71% | −0.33% | 2.44% | 50.0 / 50.0 |
| zipf | 10,688 | 23.3 | 3.50% | 2.42% | 9.49% | 12.74% | 21.42% | −1.77% | 4.41% | 38.2 / 61.8 |
| cardinality K=100 | 8 | 95.0 | 2.28% | 1.84% | 4.37% | 4.37% | 4.37% | +2.28% | 2.45% | 100 / 0 |
| cardinality K=1,000 | 8 | 949.5 | 3.00% | 2.59% | 6.93% | 6.93% | 6.93% | +3.00% | 3.56% | 100 / 0 |
| cardinality K=10,000 | 8 | 9,506.3 | 1.38% | 1.25% | 2.90% | 2.90% | 2.90% | −1.13% | 1.67% | 25 / 75 |
| cardinality K=50,000 | 8 | 47,502.3 | 2.03% | 2.42% | 3.34% | 3.34% | 3.34% | −1.90% | 2.26% | 12.5 / 87.5 |

Notes: (measured) Baseline/repeated/zipf from container runs; cardinality trials are only 8 per K, so p95/p99 there equal the max — treat as indicative. Repeated-profile estimates are quantized (the same 500 tenant client IDs recur in every group, so HLL register states correlate across groups; effective independent estimates ≈ 4 tenants, not 320). Estimator: dense classic HLL + linear counting at small range; **no sparse representation and no HLL++ bias-correction tables** (Spark's `approx_count_distinct` includes them). Theoretical RSE for 512 registers ≈ 1.04/√512 ≈ 4.6%; observed MARE ≈2.7% at baseline is consistent (MARE ≈ 0.8·σ for near-normal error, plus linear-counting help at n≈187). Small-K bias (+2–3% at K≤1,000, 100% overestimation in 8 trials) reflects the JS estimator's small-range behaviour, not a Spark measurement.

### 5.2 CMS frequency estimation and ranking (endpoints profile, unconditional)

| Domain D | Top-1 agreement | Top-5 recall | CMS MARE (all candidates) | Median | p95 | Max | Signed bias |
|---|---|---|---|---|---|---|---|
| 2 | 100% | 1.00 | 0% | 0% | 0% | 0% | 0% |
| 10 | 100% | 1.00 | 0% | 0% | 0% | 0% | 0% |
| 100 | 100% | 1.00 | 0% | 0% | 0% | 0% | 0% |
| 1,000 | 100% | 0.80 | **170.02%** | 133.33% | 442.86% | 828.57% | +170.02% |

(measured; 4 groups × 20,000 events per domain; candidates from SpaceSaving(1000) as in Spark's `approx_top_k`; errors over **all** endpoints, not only Top-1 matches; RMSE at D=1000 = 220.48%, overestimation 88.8% of items.) At D=1,000 the heavy hitters still rank first, but low-count tail items (true counts ~1–20) are inflated by collisions with heavy items sharing counters — exactly the CMS one-sided error. Frequency estimates are therefore trustworthy only for heavy items at large domains, and exact there too at D≤100.

### 5.3 Verified gateway endpoint domain (production source)

The gateway's endpoint domain is **exactly four** categories — `/v1/chat/completions`, `/v1/responses`, `/v1/messages`, `/v1/embeddings` — from `EventGenerator.endpointModels` (ChatGPT-family models on the first two, Claude on `/v1/messages`, embeddings on `/v1/embeddings`). The current Spark grouping is tenant × model, so per group the candidate domain is **1 endpoint by default and at most 2** (GPT models under the multi-endpoint generator setting). The earlier "two-endpoint" shorthand referred to that per-group candidate count, not the gateway domain. For this known, fixed domain of four, exact counters (≤2 counters per group, ~tens of bytes) dominate CMS (10,880 B/group fixed + per-event hashing) on memory, update cost, and accuracy simultaneously — CMS's value only appears when the candidate domain is large or unknown, as in the synthetic D=1,000 profile. The D≤100 crossover observed here is harness- and workload-specific (20,000 events/group, JS), **not** a universal threshold.

## 6. Performance results (batch timing; sampled latencies separate)

Update cost, median ns/event over pre-generated batches (warm-up + reps as labelled; batch includes fresh-state allocation per rep; min–max dispersion in parentheses):

| Profile | Exact | Sketch (+candidates) | Ratio |
|---|---|---|---|
| baseline (7 reps) | 201.2 (132.0–337.3) | 385.3 (298.4–622.1) | sketch ~1.9× slower (median) |
| repeated | 68.5 | 110.9 | sketch 1.6× slower |
| zipf | 69.6 | 200.4 | sketch 2.9× slower |
| cardinality K=100 | 569.7 | 3,791.4 | allocation-dominated tiny batch — indicative only |
| cardinality K=1,000 | 417.5 | 1,254.7 | allocation-dominated — indicative only |
| cardinality K=10,000 | 117.1 | 249.6 | sketch 2.1× slower |
| cardinality K=50,000 | 180.0 | 103.1 | sketch 1.7× faster |
| endpoints D=2 | 159.1 | 144.2 (incl. SpaceSaving) | parity |
| endpoints D=10/100/1,000 | 56.5 / 83.7 / 68.5 | 225.4 / 198.9 / 133.5 | exact 2–4× faster |

Sampled per-event latencies (every 997th event, fresh strings; GC outliers counted, not removed): baseline exact p50 620 ns / p95 1,758 / p99 2,905 (1 sample >1 ms) vs sketch p50 255 / p95 455 / p99 1,539 (0 samples >1 ms). The sampled and batch methods disagree because batch reps reuse the same string objects (V8 caches string hashes, favouring exact) while sampled events are freshly parsed strings. Both are reported; neither is a JVM measurement.

Finalize cost per group (µs, mean/p50/p95/p99): baseline exact 3.54/1.19/6.27/13.77 vs sketch 9.95/8.92/11.34/32.13. Sketch finalize (512-register reduction + candidate ranking) is consistently more expensive per group than exact finalize (iterate set + sort ≤2 endpoints) at these cardinalities.

Amortized computation (batch-median update total + measured finalize total, ÷ actual events — not a hardcoded group size):

| Profile | Exact ns/event | Sketch ns/event | Speedup (exact/sketch) |
|---|---|---|---|
| baseline (7 reps) | 224.5 | 447.8 | 0.50× |
| repeated | 69.6 | 115.8 | 0.60× |
| zipf | 74.6 | 221.5 | 0.34× |

(measured/calculated; benchmark-level computation only — not Spark end-to-end throughput.)

### 6.1 Controlled strings experiment (resolving batch vs sampled)

Same 600,000 events, seed, order, warm-up and 7 repetitions for both workloads; string generation excluded from timing in both; the two workloads are never merged. Instrumentation overhead measured at ≈50 ns per `hrtime.bigint()` call pair (loop-dominated estimate) — material at these operation sizes, which is why batch timing is primary.

| Workload | Exact batch median (min–max) | Sketch batch median (min–max) |
|---|---|---|
| A. Cached strings (identical objects reused) | 103.3 (102.8–116.8) ns/event | 215.5 (181.8–255.7) ns/event |
| B. Fresh strings (new equivalent strings per rep/path) | 196.1 (188.7–338.9) ns/event | 297.6 (228.0–496.1) ns/event |

Sampled latencies (every 997th event, separate method): cached — exact p50 219 ns vs sketch p50 192 ns; fresh — exact p50 348 ns vs sketch p50 247 ns (p95: 1,738 vs 595 fresh). Interpretation (measured + calculated): V8 hash caching is real and quantified — fresh strings cost exact ≈+93 ns/event at the median (103→196) because the runtime must hash each new string once, while sketch hashing (explicit FNV over characters) is unaffected (+82 ns, mostly allocation/GC noise). Hash caching therefore explains part of the exact path's fresh-string penalty, but **not** the ranking reversal: in batch timing exact is faster under *both* workloads, while sampled timing (with ~50 ns/call instrumentation on both segments, inside a loop that also maintains the other structure) favours sketch at p50. The **fresh-string workload better represents ingestion** (Spark receives freshly parsed JSON strings per event, whose hash is computed on first use), so fresh-batch numbers are the ones to cite for ingestion-like paths — still JS-only evidence that does not predict JVM behaviour. No superiority claim is made for either path on CPU from this harness.

## 7. Memory results

| Representation | Size |
|---|---|
| Sketch state per group (fixed) | HLL 512 B + CMS 10,880 B (272×5×8 B) = **11,392 B**, independent of distinct count |
| Spark-serialized CMS per group (measured in Atlas) | 11,276 B (consistent: counters + serialization overhead) |
| Exact distinct clients | Grows linearly: 95 → 47,502 entries/group across the cardinality sweep (ID text alone reached 2,573 chars/group at baseline; collection overhead excluded) |
| Exact endpoint counters | D entries (2–1,000 in the endpoints profile) vs fixed 10,880 B CMS |

Heap-delta measurement (`--expose-gc`, median of 3): baseline reps [195,024, −8,880, 0] bytes → median 0. **Inconclusive** — pre-generated event strings already reside in the heap, so building states from them barely moves heapUsed. No heap-savings claim is made from this harness; the memory argument rests on logical/serialized sizes above. (measured: logical sizes and serialized bytes; theoretical: counter sizing; assumption: exact-entry overhead excluded.)

## 8. Spark cross-validation

Verified against the real configuration (`ProbabilisticSketches.scala`, `FrequencyAnalytics.scala`, `HllClientAnalytics.scala`): HLL `relativeError=0.05` per tenant×model×minute; CMS ε=0.01, confidence 0.99, seed 42, `approx_top_k` pool 100 / maxTracked 1,000, TopN 10, ranking UDF over candidates. Spark-side measured results (FINAL_REPORT.md §4.2, stored Atlas data, 544 groups at mean 111.5 distinct/group): HLL mean abs. error 2.34% (p95 5.93%), CMS Top-1 agreement 99.1%, serialized CMS 11,276 B/group, exact scan of 104,254 raw documents ≈4.0 s. Differences vs this harness: hash functions (Murmur3 vs FNV+splitmix), HLL++ sparse/bias correction vs classic HLL, candidate generation (`approx_top_k`/SpaceSaving in Spark — mirrored in the endpoints profile here), and JVM vs JS runtimes (timings do **not** transfer). Accuracy and serialized-size conclusions are consistent across both.

## 9. Limitations

- JS harness timings are algorithmic/indicative; they do not predict Spark/JVM throughput or latency. End-to-end streaming latency under load (producer→window emission) still needs a dedicated pipeline load test.
- Heap-delta memory measurement was inconclusive (see §7); memory conclusions use logical entry counts and serialized sizes.
- Cardinality sweep has 8 trials per K (p95/p99 = max); repeated profile's HLL estimates correlate across groups sharing the tenant pool.
- CMS tail-frequency error at D=1,000 is real but workload-specific (20,000 events/group); Spark's gateway endpoint domain is 4, where exact counters dominate on every axis measured.
- Batch repetitions reuse string objects (hash caching favours exact by ~93 ns/event at the median, quantified in §6.1); sampled latency uses fresh strings. Both methods are reported separately; per-event CPU ranking at nanosecond scale is method-sensitive in JS and no JVM transfer is claimed.
- Repeated-profile (3-rep) and zipf/cardinality/endpoints rows predate the 7-rep default; baseline and strings rows use 7 reps. Dispersion is wide under concurrent stack load — medians are indicative, with no statistical-significance claim.

## 10. Engineering recommendations

| Metric | Recommendation | Basis |
|---|---|---|
| Request/error counts, financial cost | Exact counters (unchanged) | Already exact in Stream B; cheapest and exact |
| Unique clients | HLL++ (already in Stream B) | Validated error ≈2–3% at scale; fixed 512 B/group vs unbounded exact sets (47,502 entries at K=50k) |
| Endpoint frequencies, domain ≤ ~100 known endpoints | **Exact counters** (supported by this benchmark) | Exact, faster updates (56–159 vs 144–225 ns/event) and ≤100 entries vs 10,880 B CMS |
| Endpoint frequencies, large/unknown domain | CMS + `approx_top_k`/SpaceSaving candidates (current Spark design) | Top-1 preserved at D=1,000; trust heavy hitters only — tail estimates measured +170% mean error |

Next steps for the real pipeline (not done here, by constraint): an end-to-end load test at 1,000+ events/sec measuring window-emission latency percentiles; persisted per-window exact-vs-estimate evaluation inside Spark; and a decision record if endpoint aggregation ever moves from CMS to exact counters for the known 4-endpoint domain.
