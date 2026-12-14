# AI Gateway Observability — Final Report

*Real-time AI-gateway usage analytics with Apache Kafka, Spark Structured Streaming, MongoDB Atlas, and probabilistic sketches (HLL++ and Count-Min Sketch). Evaluation measurements in Section 4–5 were taken on 2026-12-14 against the data stored in Atlas; their scope is stated where they are used.*

## 1. Introduction

AI gateways route large-language-model requests on behalf of many tenants. Operating such a gateway creates a continuous stream of request events: who called, which model and endpoint, how many input/output tokens, how long it took, and whether it succeeded. The operational questions are per-minute and per-tenant/per-model: *How many requests and tokens were consumed, at what estimated cost, error rate and latency? How many distinct clients were active? Which endpoints are currently hottest?* Traffic is also the billing-relevant quantity: token consumption and its estimated price are the primary cost drivers.

Two properties make this a streaming problem rather than a reporting query. First, the useful answers are time-windowed (per minute) and must appear while the traffic is still current. Second, two of the questions — distinct/active clients and per-endpoint frequency — would need state that grows with the number of distinct clients and endpoints if computed exactly for every tenant/model/window combination. The system therefore keeps exact aggregates where they are cheap (counts, sums, averages) and uses bounded-memory probabilistic structures where exact state would grow (cardinality and frequency), then merges both into one record per tenant × model × minute.

The data is synthetic: a Scala generator simulates gateway requests (Section 3.1), so no production traffic or user data is involved; emails exist only in hashed form after sanitization. The audiences for the results are gateway/platform operators deciding capacity and investigating errors hotspots, and evaluators verifying the pipeline end-to-end (the accompanying web dashboard reads the same Atlas collections and is the presentation surface).

## 2. System architecture

```
                 +----------------------+
                 | Scala event          |  100 events/s (default)
                 | generator            |  4 tenants, 8 models, 4 endpoints
                 +----------+-----------+
                            |  JSON, key = tenantId
                            v
                 +----------------------+
                 | Apache Kafka (KRaft) |  topic ai-gateway-events
                 | 3 partitions, RF = 1 |  acks=all, idempotent producer
                 +----------+-----------+
                            |  readStream, startingOffsets=latest
                            v
        +--------------------------------------------------+
        | Spark Structured Streaming (GatewayStreamingApp) |
        |  parse JSON -> validate -> hash email (SHA-256)  |
        |  -> attach estimated cost from token prices      |
        +-------------------+------------------------------+
                            |
              +-------------+-------------+
              |                           |
              v                           v
   +---------------------+   +----------------------------------+
   | Stream A            |   | Stream B                         |
   | sanitized raw rows  |   | dedup by requestId, watermark    |
   | (+ duplicate flag)  |   | 2 min, 1-min windows by          |
   |                     |   | tenant x model:                  |
   |                     |   |  exact aggregates                |
   |                     |   |  + HLL++ unique clients          |
   |                     |   |  + CMS Top-10 endpoints          |
   |                     |   |  merged on window/tenant/model   |
   +----------+----------+   +----------------+-----------------+
              |                              |
              v                              v
   +---------------------+   +----------------------------------+
   | MongoDB Atlas       |   | MongoDB Atlas                    |
   | raw_request_logs    |   | minute_usage_metrics             |
   | (_id = requestId)   |   | (_id = tenant_model_window)      |
   +----------+----------+   +----------------+-----------------+
              |                              |
              +---------------+--------------+
                              |  read-only queries
                              v
                 +--------------------------+
                 | Next.js web dashboard    |
                 | totals, 60-min series,   |
                 | per-model use, estimated |
                 | top endpoints, raw logs  |
                 +--------------------------+
```

Component responsibilities:

- **Producer** (`producer/EventGenerator.scala`, `producer/GatewayProducer.scala`): generates one JSON event per request and publishes it to Kafka keyed by `tenantId`. It can emulate status distributions (default 94% 200 / 4% 429 / 2% 500), token/latency behaviour per status, and — behind generator knobs (`GEN_CLIENTS_PER_TENANT`, `GEN_MULTI_ENDPOINT`, Pareto, spikes/dips, duplicates, out-of-order, malformed) — cardinality stress for sketch evaluation, enabled live for the Section 4.2 experiment.
- **Kafka**: buffers events in topic `ai-gateway-events` (3 partitions, replication factor 1 in the local deployment), decoupling ingestion from processing.
- **Streaming core** (`streaming/KafkaSource.scala`, `streaming/SanitizerAndCost.scala`): reads the topic (`startingOffsets=latest`), parses JSON permissively against the event schema, drops invalid rows, removes raw email PII (`user_email` is replaced by its lowercase SHA-256 hash), and attaches `estimated_cost_usd` from per-model reference token prices (unknown models fall back to the highest chat rate instead of costing $0).
- **Stream A** (`sink/RawLogsSink.scala`): writes sanitized rows to `raw_request_logs`, adding a per-micro-batch `is_possible_duplicate` flag; documents are upserted by `requestId`.
- **Stream B** (`streaming/AnalyticsMerger.scala` + sketches): deduplicates by `requestId` once so all branches see the same population, applies a single 2-minute event-time watermark, computes exact 1-minute aggregates by tenant × model, estimates unique clients with HLL++ and endpoint frequencies/ranking with a Count-Min Sketch, and inner-joins the three branches on `(window_start, window_end, tenant_id, model)`.
- **Storage** (`sink/MongoClientFactory.scala`, `sink/MetricsSink.scala`): MongoDB Atlas collections `raw_request_logs` and `minute_usage_metrics` with idempotent bulk upserts and deterministic document IDs, so retries rewrite instead of duplicating.
- **Dashboard** (separate Next.js frontend): read-only presentation over the same collections — all-time landing totals, last-60-minutes Requests/Errors/Estimated-cost series, sortable per-model usage, per-window estimated top endpoints, and the latest 15 raw requests. It derives pipeline freshness from stored-data age, never from page-load success.

## 3. Implementation

### 3.1 Data and Kafka setup

Each event is a compact JSON object with 11 fields: `requestId` (UUID), `timestamp` (epoch milliseconds), `tenantId`, `clientId`, `endpoint`, `model`, `inputTokens`, `outputTokens`, `latencyMs`, `statusCode`, `user_email`. The generator draws from 4 tenants (each with 2 client IDs), 4 endpoints mapped to 8 models (`/v1/chat/completions` → GPT-4o/-mini; `/v1/responses` → GPT-4.1/-mini; `/v1/messages` → Claude 3.5 Sonnet/Haiku; `/v1/embeddings` → text-embedding-3-small/large), and status-dependent token/latency rules (embeddings have zero output tokens; 401/429 fast-reject with zero tokens; 504 up to 30 s latency).

Infrastructure runs from `docker-compose.yml`: a single-node KRaft Kafka broker (`apache/kafka:4.4.0`, auto-create topics disabled), a one-shot `topic-init` job that creates `ai-gateway-events` with 3 partitions and replication factor 1, a Spark master/worker pair (`apache/spark:4.3.0-scala2.13-java21-ubuntu`, worker 2 cores / 2 GB), the streaming application container submitted to the cluster, and the producer container publishing at `EVENTS_PER_SECOND=100` by default in Compose (the application config default is 50; the rate is validated to 1–1,000,000/s). Producer settings are `acks=all`, idempotent producer enabled, `max.in.flight.requests=5`. Keying records by `tenantId` keeps a tenant's events on one partition. The same topic creation is also available as `scripts/create-topic.sh`.

### 3.2 Streaming Spark jobs

The entrypoint `GatewayStreamingApp` builds one Spark session (the legacy untyped-UDF flag is enabled because the CMS ranking UDF uses that API under Spark 4.3; `spark.sql.shuffle.partitions=16` is tuned to the single 2-core worker — the default 200 made micro-batches take minutes) and starts two checkpointed streaming queries over one shared sanitized stream:

- **Stream A (raw logs):** `writeStream.foreachBatch` flags possible duplicates within each micro-batch (`count` over a window partitioned by `requestId`) and bulk-upserts documents with `_id = requestId` to `raw_request_logs`. Checkpoint: `checkpoints/gateway/stream-a-raw-logs`.
- **Stream B (merged metrics):** normalize → watermark (2 minutes on event time) → `dropDuplicates(requestId, eventTime)` → three branches on the same population: (i) exact aggregates per 1-minute window × tenant × model (total/success/client-error/server-error requests, error rate, input/output/total tokens, total estimated cost, average and maximum latency); (ii) HLL++ distinct clients; (iii) CMS endpoint sketch + `approx_top_k` candidates ranked by a UDF into Top-10 `top_endpoints`. Branches are inner-joined on the four grouping keys with null-fill, then written by `MetricsSink` under `checkpoints/analytics/stream-b-metrics` as upserts with `_id = "<tenant_id>_<model>_<window_start>"`.

### 3.3 Batch Spark jobs

*No batch job exists in this repository.* The Scala sources contain no batch main class and no `spark.read` batch pipeline; the only job entrypoint is the streaming `GatewayStreamingApp` (assembly `mainClass`). The sink's `foreachBatch` is a Structured Streaming micro-batch sink API, not a batch job. [Not in repo — a batch backfill/recomputation job, if the team built one outside this repository, should be described here.]

### 3.4 Storage design

MongoDB Atlas (database `ai_gateway`) holds both collections; there is deliberately **no MongoDB service in `docker-compose.yml`** — persistence is the managed Atlas deployment reached via `MONGO_URI`. `raw_request_logs` stores one sanitized document per request (fields mirror the event plus `user_email_hash`, `estimated_cost_usd`, `is_possible_duplicate`; `_id = requestId`). `minute_usage_metrics` stores one document per tenant × model × minute (window start/end, request/token/cost/latency/error aggregates, `estimated_unique_clients`, `endpoint_item_count`, the serialized CMS sketch bytes, and ranked `top_endpoints` sub-documents of `{rank, endpoint, estimated_requests}`). Both sinks use idempotent bulk upserts, matching the at-least-once behaviour of the streaming writes. Indexes ensured on first access by `MongoClientFactory` (verified present in the measured deployment): `raw_request_logs {tenantId: 1, timestamp: -1}` (plus `_id` and a `timestamp` index) and `minute_usage_metrics {tenant_id: 1, model: 1, window_start: -1}`.

## 4. Probabilistic data structures

### 4.1 Structures and parameters

| Structure | Use in this system | Parameters (code defaults) |
|---|---|---|
| HyperLogLog++ (`approx_count_distinct`) | Estimated unique `clientId`s per tenant × model × 1-minute window → `estimated_unique_clients` | `relativeError = 0.05` (σ ≈ 5%) |
| Count-Min Sketch (`count_min_sketch`) | Estimated endpoint frequencies per tenant × model × minute; serialized sketch stored per window (`cms_endpoint_bytes`) | `epsilon = 0.01`, `confidence = 0.99` (δ = 0.01), `seed = 42` |
| `approx_top_k` (candidate discovery) | Candidate endpoints later ranked by CMS estimates | pool `100`, max tracked `1000`; final Top-N `10` |

Grouping is identical across exact and sketch branches: 1-minute tumbling windows on event time with a 2-minute watermark, grouped by tenant and model, over the same deduplicated population. The CMS branch keeps the sketch bytes and ranks candidates with a UDF (`CountMinSketch.readFrom(...).estimateCount(...)`, ties broken by endpoint name).

### 4.2 Comparison with exact computation: error

Evaluation was performed read-only on 2026-12-14 against the Atlas data stored by the pipeline (5 metric windows, 21:46–22:22 UTC on 2026-12-13; 160 tenant×model×minute groups; 21,548 stored raw documents). Two honest limitations bound this evaluation: (a) in the generator each tenant has only 2 client IDs and each model maps to exactly 1 endpoint, so per-group exact cardinality is 2 and per-group distinct endpoints is 1; (b) the stored raw collection overlaps the metrics in only 2 of the 5 windows (64 of 160 groups), because the two streams checkpoint independently and the stored slice is partial. Within those bounds:

| Quantity | Comparison | Result |
|---|---|---|
| HLL++ unique clients | Stored estimate vs. exact `countDistinct(clientId)` recomputed from raw logs (64 overlapping groups) | Exact distinct = 2 in all 64 groups; estimate = 2 in all 160 stored groups; mean/max absolute relative error = **0.00** on the overlapping groups |
| CMS Top-1 endpoint | Stored Top-1 endpoint vs. exact top endpoint from raw logs (64 groups) | Match rate **100%** (64/64) — degenerate case: 1 endpoint per model in the generator |
| CMS frequency estimate | Stored `estimated_requests` vs. Stream B's own exact `endpoint_item_count` (160 groups) | Equal in **160/160** groups; mean/max absolute relative error = **0.00** |

The CMS zero error is expected here, not a validation of the ε bound: with a single distinct item per group there are no cross-item hash collisions to inflate the minimum counter, so the estimate equals the true count. Likewise HLL++ is exact in its sparse regime at cardinality 2, so the 5% σ is not stressed. An apparent CMS overestimate of +27% appears if raw-log counts are used as ground truth for the overlapping windows, but that is an artifact of the incomplete raw slice (e.g. one window stores 1,014 raw documents against ~6,000 Stream-B requests); against Stream B's deduplicated population the CMS estimates are exact. A meaningful error evaluation requires a generator configuration with many clients per tenant and several endpoints per model (the generator already exposes Pareto client skew and configurable status mixes behind knobs, off by default).

**Cardinality-stress experiment (2026-12-14).** To validate the sketches beyond the default demo cardinalities, the generator's new knobs were enabled live (`GEN_CLIENTS_PER_TENANT=200`, `GEN_MULTI_ENDPOINT=true` — GPT models served via both `/v1/chat/completions` and `/v1/responses`; defaults remain 2 clients/tenant and one endpoint per model). After ~20 minutes at 100 events/sec (104,254 raw events scanned; 544 tenant×model×minute groups with matching raw and metric documents), exact recomputation from `raw_request_logs` gave:

| Quantity | Measured result |
|---|---|
| Exact distinct clients per group | mean 111.5 (p50 114, max 134; pool 200/tenant) |
| HLL++ absolute relative error | **mean 2.34%**, p50 1.83%, p95 5.93%, max 8.41% (n=544); mean signed bias +0.63% |
| Distinct endpoints per group | mean 1.5 (GPT groups: 2; others: 1) |
| CMS Top-1 agreement with exact ranking | **99.1%** (539/544; disagreements are near-tie orderings) |
| CMS frequency error on agreed Top-1 | 0.00 mean/max absolute relative error (≤2 items/group: no counter collisions inflate the minimum) |
| CMS serialized size | 11,276 bytes/group, constant across all 544 groups |
| Exact distinct-state size (proxy) | 111 client IDs/group on average, 1,276 characters of ID text per group (Java set overhead not counted) |

The HLL++ result validates the configured 5% relative-error target at realistic per-group cardinality: observed mean absolute error (2.3%) and p95 (5.9%) are consistent with σ ≈ 5%. The CMS Top-1 agreement (99.1%) shows the sketch ranking reproduces the exact hottest endpoint even with two candidate endpoints per GPT group; its frequency estimates remain exact here because endpoint cardinality per group is inherently tiny (a handful of real API endpoints), so the ε·N bound is not approached. Reproduce with `frontend/scripts/evaluate-sketches.cjs` (`START_ISO=... node scripts/evaluate-sketches.cjs` after `npm ci` in `frontend/`).

### 4.3 Comparison: memory

| Quantity | Exact | Sketch (measured/theoretical) |
|---|---|---|
| Unique clients per group | Set of observed client IDs — **2 entries** in this generator (≤2 per tenant) | Fixed-size HLL++ registers sized by Spark from the 5% target; the register state is **not persisted** (only the resulting Long estimate is stored), so runtime register memory was not measured in this project *[blank: not measured]* |
| Endpoint frequencies per group | Hash map endpoint→count — **1 entry** in this generator | **11,276 bytes serialized per group** (measured: identical for all 160 stored sketches; ≈1.80 MB total across the slice). Theoretical sizing for ε=0.01, δ=0.01 is width ⌈e/ε⌉=272 × depth ⌈ln(1/δ)⌉=5 = 1,360 counters per group, consistent with the measured serialized size |

At demo cardinality the sketch uses *more* memory than the exact structures (11.3 KB/group vs. a 1–2 entry map/set). The sketch advantage is asymptotic: exact state grows with distinct clients/endpoints per group, while sketch state is fixed by the error parameters regardless of stream length.

### 4.4 Comparison: time

No runtime benchmark harness exists in the repository *[blank: throughput/latency benchmark results, e.g. at the 1,000 events/sec setting suggested in `application.conf`, were not recorded]*. Two time quantities are measurable from the configuration and the stored data. (i) *Emission latency:* with a 2-minute watermark, a minute window cannot be emitted before window_end + 2 min; in a live probe on 2026-12-13 the newest stored window end lagged the fetch time by ≈2.8 minutes, consistent with watermark + micro-batch delay. (ii) *Exact recomputation cost:* re-deriving exact per-group distinct counts and endpoint frequencies offline from the 21,548 stored raw documents (single-threaded script including the Atlas fetch) took ≈1.2 s; reading the stored sketch estimates for the same groups is a document read (the estimates are precomputed at ingest). These numbers describe the evaluation, not Spark runtime. A standalone severe-load harness (`benchmark/load-test.cjs`, rerun with `docker compose --profile test run --rm benchmark`) additionally measures per-event update and per-window finalize latency percentiles (p50/p95/p99) for exact vs sketch aggregation over 2,000,000 events; see `BENCHMARK.md`.

## 5. Results

Measured stored slice (2026-12-14; metrics windows 21:46–22:22 UTC, 2026-12-13 — a partial stored slice, see Section 4.2):

| Metric (Stream B aggregates, 160 groups) | Value |
|---|---|
| Requests | 20,343 |
| Tokens (input + output) | 67,583,234 |
| Estimated cost (reference prices) | $150.60 |
| Errors (4xx + 5xx) | 1,214 → **5.97%** error rate |
| Raw status distribution (21,548 stored docs) | 200: 20,195 (93.7%) · 429: 897 (4.2%) · 500: 456 (2.1%) |

The status mix and error rate match the generator's configured 94% / 4% / 429 / 2% 500 profile (≈6% errors), confirming the counters track the injected distribution. Per-model aggregates (same slice, sorted by estimated cost):

| Model | Requests | Tokens | Est. cost | Error rate |
|---|---|---|---|---|
| claude-3-5-sonnet | 2,537 | 9,552,626 | $57.87 | 6.31% |
| gpt-4o | 2,550 | 9,836,972 | $43.51 | 5.88% |
| gpt-4.1 | 2,530 | 9,785,768 | $34.29 | 5.26% |
| gpt-4.1-mini | 2,565 | 9,750,975 | $6.92 | 6.08% |
| claude-3-haiku | 2,504 | 9,590,587 | $4.77 | 6.19% |
| gpt-4o-mini | 2,532 | 9,541,067 | $2.51 | 5.81% |
| text-embedding-3-large | 2,606 | 4,857,868 | $0.63 | 5.87% |
| text-embedding-3-small | 2,519 | 4,667,371 | $0.09 | 6.35% |

Insights: (1) **Cost is concentrated, traffic is not.** Requests are near-uniform across models (~2,500 each), but the two most expensive models (Claude 3.5 Sonnet + GPT-4o) account for $101.38 of $150.60 (≈67%) of estimated cost, while the two embedding models carry ≈25% of requests for ≈0.5% of cost — token price, not request count, drives spend. (2) **Error rate is uniform ≈6%** across models (5.3–6.4%), i.e. generated by the status mix rather than a model-specific failure; in a real gateway this table is where a model-specific 429/5xx spike would be spotted. (3) **Sketches are exact at demo cardinality** (Section 4.2): unique-client estimates equal the exact count (2 per group) and CMS top-endpoint estimates equal Stream B's exact counts in all 160 groups. (4) **Freshness is explicit:** because the dashboard derives Live/Stale from stored-data age with a 3-minute threshold on the newest signal (window end or last raw event), a stopped pipeline shows *Stale/No data* instead of a successful-fetch indicator.

Charts: the dashboard renders the last-60-minutes Requests/Errors/Estimated-cost series, per-model bars/tables, and endpoint tables from these collections. *[Blank screenshot/chart image: no chart image is stored in this repository — capture from the running dashboard for the printed report.]*

## 6. Challenges and limitations

- **Default demo cardinality is still small.** With the default generator settings (2 clients per tenant, 1 endpoint per model) the sketches are exact; the cardinality-stress experiment (200 clients/tenant, GPT multi-endpoint, Section 4.2) validates HLL++ at ~111 distinct clients/group (mean error 2.3%), but internet-scale cardinalities and higher rates (e.g. the suggested 1,000 events/sec) remain unbenchmarked, and CMS frequency error is still 0 at ≤2 endpoints/group by construction.
- **Independent stream checkpoints can diverge.** Stream A and Stream B checkpoint separately; after restarts the stored raw slice overlapped the metrics in only 2 of 5 windows, which limits exact-vs-estimate auditing from storage alone. `startingOffsets=latest` also means events produced while Spark is down are never processed.
- **No automated tests are present.** `build.sbt` declares ScalaTest (test scope, serial execution) and the README describes a test tree, but `src/test` does not exist in the repository; validation was by running the pipeline and inspecting outputs/dashboard.
- **Failover is not demonstrated locally.** `scripts/verify-replica-set.sh` and `scripts/simulate-failover.sh` are empty (0-byte) placeholders; Kafka runs single-node with replication factor 1, and MongoDB high availability is whatever the managed Atlas deployment provides — none of it was exercised by a local failover test.
- **Documentation drift.** The project hub subtitle and parts of the README describe Spark 3.5.3 / Scala 2.12, a 3-node MongoDB replica set, and a Bloom-filter duplicate check; the implemented system is Spark 4.3.0 / Scala 2.13.18 (`build.sbt`), Kafka 4.4.0 single-node (`docker-compose.yml`), Atlas-managed MongoDB, and duplicate handling by `requestId` deduplication/upsert (the per-batch flag in Stream A is a rolling `count` over the micro-batch, not a Bloom filter). Estimates follow the code.
- **Estimates are only as good as their assumptions.** Cost uses hardcoded reference prices with a highest-rate fallback for unknown models; HLL++ estimates are per-window and must not be summed across windows (the dashboard therefore does not display a summed unique-client total); events arriving >2 minutes late are dropped from Stream B by the watermark.
- **With more time:** (i) add the missing unit/integration tests, starting with sanitizer, merger-join and sketch-vs-exact properties; (ii) extend the sketch benchmark to higher rates and Pareto-skewed clients (1,000+ events/sec), measuring error/memory/time against exact Spark aggregations (the 100 events/sec, 200-clients/tenant point is measured in Section 4.2); (iii) persist a per-window evaluation table (exact vs. estimated) so error is auditable from storage; (iv) implement the replica-set verification/failover scripts and a multi-broker topic (RF ≥ 3); (v) surface per-window unique-client estimates in the dashboard correctly (per window, never summed) and add a batch backfill job for late data; (vi) externalize token prices to configuration.

## 7. Contribution statement

Division follows the project hub's file-ownership contracts (zero-conflict, single-responsibility files; shared final-phase wiring), corroborated by repository commit history.

| Member | Contribution |
|---|---|
| Mohammed Abu Labdeh (Member 1 — Stream A) | Event contract and generator (`model/GatewayEvent.scala`, `producer/EventGenerator.scala`), Kafka ingestion/parsing (`streaming/KafkaSource.scala`), sanitization and cost estimation (`streaming/SanitizerAndCost.scala`), raw-logs sink (`sink/RawLogsSink.scala`) |
| Qusai Nazzal (Member 2 — Stream B) | Kafka producer (`producer/GatewayProducer.scala`), exact windowed analytics (`streaming/WindowAnalytics.scala`), exact+HLL++ +CMS merger (`streaming/AnalyticsMerger.scala`), metrics sink (`sink/MetricsSink.scala`); late integration fixes to the generator pipeline |
| Shadi Sawalha (Member 3 — team leader) | Configuration (`config/AppConfig.scala`), probabilistic sketches HLL++ and CMS (`streaming/ProbabilisticSketches.scala` and components), MongoDB client factory/upserts and indexes (`sink/MongoClientFactory.scala`), Docker infrastructure (`docker-compose.yml`), streaming entrypoint (`streaming/GatewayStreamingApp.scala`, shared final phase), team coordination |
| All members | End-to-end integration, live-system verification against the dashboard, and this report. Frontend (Next.js dashboard) commits in its repository are authored by Shadi Sawalha; the hub ownership list covers the Scala backend, so frontend task allocation beyond commit authorship is not documented in the sources available *[blank: frontend division of work]* |

*Student IDs and sections are not recorded in the repository or the project hub and must be added by the team.*

## Acknowledgement of AI use

An AI assistant (Muse Ember, accessed via OpenCode) was used during development and report preparation for code review, frontend QA and the resulting bug fixes, read-only measurement scripts (sketch-vs-exact comparison), and drafting/editing assistance for this report and the README. The team members reviewed the resulting code, measurements, and text before including them, checked reported numbers against the repository and stored data, and take full responsibility for the final system and report. No measurement in this report was taken from the AI assistant without verification against code or stored data; quantities that could not be verified are explicitly marked as not measured/not in the repository.
