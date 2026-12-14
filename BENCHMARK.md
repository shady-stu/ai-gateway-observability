# Benchmark — Exact Aggregation vs Probabilistic Sketches (Severe Load)

Standalone harness in `benchmark/load-test.cjs` (no application code was modified to produce these numbers). It replays a deterministic synthetic stream (seed 42) at large cardinality and compares, per tenant×model×minute group, an **exact** implementation (hash set of client IDs + hash map of endpoint counts) against **HLL++** (512 registers, σ ≈ 4.6%) and a **Count-Min Sketch** (width 272 × depth 5, ε=0.01/δ=0.01, matching the Spark configuration).

## Reproduce

```bash
docker compose --profile test run --rm benchmark
# (Compose has no `--test` flag; `test` is an opt-in Compose profile, so a
#  plain `docker compose up` never starts the benchmark.)
# Direct run without Docker:  node benchmark/load-test.cjs
# Tunables: BENCH_EVENTS, BENCH_CLIENTS_PER_TENANT, BENCH_WINDOW_EVENTS, BENCH_SEED
```

Parameters of the recorded run: **2,000,000 events**, 50,000 clients/tenant, 6,000 events per 1-minute window equivalent, 334 windows, 32 tenant×model groups, 10,688 groups compared. Events are processed back-to-back (accelerated simulation, not real-time 100 events/sec).

## Results (recorded run, Node 22)

Per-event update cost (nanoseconds, lower is better):

| Path | mean | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| Exact (Set+Map update) | 894 | 500 | 1,000 | 4,000 | 8.0 ms (GC pause) |
| Sketch (HLL add + CMS increment) | **216** | **100** | **300** | **500** | 6.0 ms (GC pause) |

Per-group window-finalize cost (microseconds):

| Path | mean | p50 | p95 | p99 |
|---|---|---|---|---|
| Exact (count distinct + sort endpoints) | 4.19 | 1.4 | 7.5 | 13.7 |
| Sketch (HLL estimate + CMS ranking) | 13.95 | 7.9 | 11.1 | 60.1 |

Finalize cost amortizes over ~187 events/group, so the sketch path is cheaper overall in this harness (≈216 + 14,000/187 ≈ 291 ns/event vs ≈894 + 4,200/187 ≈ 916 ns/event, using means). A Compose rerun reproduced the accuracy/memory figures exactly (deterministic seed) with similar timings (sketch finalize p50 8.6 µs, p99 43.0 µs in-container).

Accuracy vs exact (10,688 groups; exact distinct mean 186.8 clients/group):

| Quantity | Result |
|---|---|
| HLL++ absolute relative error | mean **2.7%**, p50 2.3%, p95 6.6%, p99 8.6%, max 13% (design σ ≈ 4.6%) |
| CMS Top-1 agreement | **100%** (10,688/10,688) |
| CMS frequency error (agreed Top-1) | 0.00% mean/max (≤2 endpoints/group: no collisions inflate the minimum counter) |

Memory per group:

| Path | State |
|---|---|
| Exact | 186.8 distinct client IDs/group on average (2,573 characters of ID text/group, excluding set/map overhead) — grows linearly with distinct count |
| Sketch | **11,392 bytes/group fixed** (512 B HLL registers + 10,880 B CMS counters), independent of distinct count and stream length |

## Cross-check against the real Spark pipeline

The harness above is an independent JS reimplementation for relative comparison; it is **not** a JVM/Spark runtime measurement. The Spark-side measurements (FINAL_REPORT.md §4.2, stored Atlas data) agree:

| Spark pipeline (measured) | Value |
|---|---|
| HLL++ error at ~111 distinct/group (544 groups) | mean 2.34%, p95 5.93% |
| CMS Top-1 agreement | 99.1% |
| CMS serialized size | 11,276 bytes/group (harness counters alone: 10,880 B) |
| Exact offline recomputation scan | 104,254 raw documents in ≈4.0 s (evaluation script) |

## Limitations

- JS harness timings are indicative, not Spark/JVM timings; percentiles include GC pauses (millisecond max outliers in both paths).
- Endpoint cardinality per group is ≤2 by gateway nature (GPT models: chat + responses), so CMS frequency error stays 0 in both harnesses; the CMS memory bound is also not approached. The HLL++ error is the quantity genuinely validated at scale.
- Exact memory is reported as entry counts + ID-text characters (a lower-bound proxy); Java/JS set overhead is excluded and would widen the exact cost further.
