# AI Gateway Observability Platform

## 1. Project Overview

The AI Gateway Observability Platform is a distributed data processing system designed to simulate, ingest, process, and analyze AI gateway API usage events. In the default Docker Compose deployment the synthetic producer publishes 100 events/sec (configurable via `EVENTS_PER_SECOND`).

The platform focuses on collecting gateway request logs, calculating estimated AI usage costs, monitoring tenant activity, and generating time-based analytics using distributed streaming technologies.

The system demonstrates how event ingestion, Structured Streaming, probabilistic sketches, and document storage can be combined behind a read-only web dashboard. Local high-availability topologies (multi-broker Kafka, self-managed MongoDB replica sets) are not part of the default Compose deployment; see Sections 5 and 8.

## 2. System Architecture

The platform follows a distributed streaming architecture consisting of four main stages:

**1. Event Generation and Ingestion**

A Scala-based event generator simulates realistic AI gateway traffic, including tenant identifiers, model names, token usage, request latency, HTTP status codes, and timestamps.

Events are published to Apache Kafka, which acts as the distributed messaging layer and temporarily buffers incoming data.

**2. Stream Processing**

Apache Spark Structured Streaming consumes events from Kafka and performs continuous processing.

The processing pipeline includes:
- Event validation and JSON parsing.
- Sensitive data sanitization.
- AI request cost estimation.
- Time-based aggregations.
- Probabilistic analytics for large-scale usage monitoring.

**3. Analytics and Metrics**

The analytics layer calculates usage metrics over time-based windows, including:
- Total requests per tenant.
- Input and output token consumption.
- Estimated AI service costs.
- Average request latency.
- Error rates and HTTP status distribution.
- Approximate cardinality and frequency statistics.

**4. Data Persistence**

MongoDB Atlas (managed deployment, reached via `MONGO_URI`) stores processed raw request records and aggregated usage metrics. There is no MongoDB service in `docker-compose.yml`; local replica-set failover is not demonstrated by this repository (see Sections 5 and 8).

**5. Presentation**

A Next.js frontend (source in `frontend/`, also developed in its own repository) reads the same Atlas collections and presents landing totals, the last-60-minutes series, per-model and per-tenant usage, estimated top endpoints, per-window unique-client estimates, freshness state, and the latest raw request logs. It runs as the `frontend` Compose service — see Section 11.

## 3. Technology Stack and Engineering Decisions

| Technology | Responsibility | Engineering Rationale |
|---|---|---|
| Scala 2.13.18 | Application development | Strong typing and native Spark ecosystem integration. |
| Apache Kafka 4.4.0 (KRaft) | Event ingestion | Distributed buffering and partitioning. The Compose broker is single-node with topic replication factor 1. |
| Apache Spark 4.3.0 (Structured Streaming) | Stream processing | Distributed computation and event-time analytics. |
| MongoDB Atlas (managed) | Data persistence | Flexible document storage for heterogeneous events and metrics; reached via `MONGO_URI`, not run in Compose. |
| Docker Compose | Infrastructure | Reproducible local deployment and service orchestration. |
| SBT | Build management | Dependency management and Scala project compilation. |

### Key Architectural Trade-offs

**Kafka vs. Direct Database Ingestion**

Kafka decouples event producers from processing and storage systems. This allows ingestion to continue independently of temporary downstream slowdowns.

The trade-off is additional infrastructure complexity and the need to manage topics, partitions, retention, and consumer offsets.

**Spark Structured Streaming vs. Batch Processing**

Structured Streaming enables continuous processing and event-time window calculations instead of waiting for complete datasets.

The trade-off is increased operational complexity and the need to handle late-arriving events, checkpointing, and processing guarantees.

**MongoDB vs. Relational Databases**

MongoDB provides flexible schemas suitable for evolving gateway event structures.

The trade-off is that complex relational queries and transactional workloads may be better suited to relational databases.

**Probabilistic Structures vs. Exact Computation**

Probabilistic data structures reduce memory consumption when analyzing large event streams.

They exchange exact results for approximate answers with controlled error characteristics, making them useful for large-scale cardinality and frequency analysis.

## 4. Probabilistic Data Structures

The platform incorporates probabilistic techniques to demonstrate memory-efficient analytics. Two structures are implemented:

- **HyperLogLog++** (`approx_count_distinct`, relative error 0.05): approximate distinct counting of clients per tenant × model × minute.
- **Count-Min Sketch** (`count_min_sketch`, ε = 0.01, confidence 0.99, seed 42) with `approx_top_k` candidate discovery: approximate endpoint-frequency estimation and Top-10 ranking per tenant × model × minute.

A Bloom filter is **not implemented** in the current code. Duplicate handling uses `requestId` deduplication before Stream B enrichment and idempotent upserts by deterministic document IDs; Stream A's `is_possible_duplicate` flag is a per-micro-batch rolling count, not a Bloom filter.

These structures complement exact Spark aggregations rather than replacing them. Their advantage is fixed, bounded state when processing high-cardinality datasets; at the demo generator's tiny cardinalities (2 clients per tenant, 1 endpoint per model) the exact structures are smaller and the sketches are effectively exact (see `FINAL_REPORT.md`, Section 4).

## 5. Fault Tolerance and Reliability

Reliability is addressed at multiple architectural levels:

**Kafka**
- Partition-based event distribution (topic keyed by `tenantId`).
- Producer `acks=all` with idempotence enabled.
- Consumer offset management via Spark checkpoints.
- Decoupling between producers and consumers.
- Note: the Compose deployment is a single broker with replication factor 1, so broker-level fault tolerance is not provided locally; raise the replication factor for a multi-broker deployment.

**Spark**
- Structured Streaming checkpoints (`gateway` and `analytics` checkpoint paths).
- Recovery from processing failures.
- Event-time window management with a 2-minute watermark.
- Configurable handling of late-arriving events (late events beyond the watermark are dropped from Stream B).

**MongoDB**
- Atlas-managed deployment (replica-set topology is managed by MongoDB Atlas, not defined in this repository).
- Idempotent bulk upserts keyed by deterministic document IDs, so at-least-once retries rewrite instead of duplicating.
- `scripts/verify-replica-set.sh` and `scripts/simulate-failover.sh` are currently empty placeholders; replica-set failover has not been demonstrated on this deployment.

The platform aims for at-least-once processing semantics where applicable. Duplicate handling and idempotent writes must be considered to prevent repeated events from producing incorrect persisted results.

## 6. Data Flow

The complete processing lifecycle is:

```text
Event Generator
      |
      v
Scala Kafka Producer
      |
      v
Apache Kafka
      |
      v
Spark Structured Streaming
      |
      v
Validation & Sanitization
      |
      v
Cost Calculation
      |
      v
Window Analytics
      |
      v
Probabilistic Analytics
      |
      v
MongoDB
  |         |
  v         v
Raw Logs   Usage Metrics
```

## 7. Project Structure

The source code is organized into independent responsibilities:

Source lives under `src/main/scala/com/aigateway/`:

- `config/`: Application configuration and environment settings (`AppConfig.scala`).
- `model/`: Event schema (`GatewayEvent.scala`), raw-log contract (`RawRequestLog.scala`), and metric contract (`MinuteUsageMetric.scala`).
- `sink/producer/`: Synthetic event generation (`EventGenerator.scala`) and Kafka publishing (`GatewayProducer.scala`).
- `streaming/`: Kafka consumption (`GatewayStreamingApp.scala` entrypoint, `KafkaSource.scala`), validation/sanitization/cost (`SanitizerAndCost.scala`), exact window analytics and merging (`WindowAnalytics.scala`, `AnalyticsMerger.scala`), and probabilistic analytics (`ProbabilisticSketches.scala`, `HllClientAnalytics.scala`, `FrequencyAnalytics.scala`, `SketchInputNormalizer.scala`).
- `sink/`: MongoDB connectivity and persistence (`MongoClientFactory.scala`, `RawLogsSink.scala`, `MetricsSink.scala`).
- `scripts/`: `create-topic.sh` (implemented); `verify-replica-set.sh` and `simulate-failover.sh` are empty placeholders.
- `resources/`: Application configuration (`application.conf`).
- Repository root: `PROPOSAL.md` (one-page proposal) and `FINAL_REPORT.md` (final report with measured sketch-vs-exact results).

There is currently **no automated test tree** in this repository (`src/test` does not exist), although `build.sbt` declares ScalaTest in test scope.

## 8. Testing and Evaluation

There is no automated test suite in this repository today (`build.sbt` declares ScalaTest, but `src/test` is absent). Validation has been performed by running the Compose stack and inspecting service logs, MongoDB Atlas collections, and the dashboard. The replica-set verification/failover scripts are empty placeholders, so failure simulation has not been demonstrated locally.

The sketch-vs-exact evaluation reported in `FINAL_REPORT.md` (Section 4) was measured read-only against stored Atlas data on 2026-12-14: HLL++ and CMS estimates were compared with exact recomputation over the overlapping stored windows. At the generator's demo cardinalities (2 clients per tenant, 1 endpoint per model) both sketches are effectively exact — that measurement does not validate the configured error bounds at scale.

No benchmark results (throughput, processing latency, or resource consumption under load) are recorded in this repository. `application.conf` notes 1,000 events/sec as a possible initial benchmark setting; it has not been benchmarked here.

## 9. Project Objectives

The primary objectives are to:

- Demonstrate distributed event ingestion using Apache Kafka.
- Implement continuous data processing using Spark Structured Streaming.
- Apply probabilistic data structures to large-scale analytics.
- Build time-based AI usage and cost monitoring.
- Demonstrate checkpoint-based recovery and idempotent writes (multi-broker Kafka replication and self-managed MongoDB replica sets are deployment options, not part of the default local stack).
- Evaluate architectural trade-offs between scalability, accuracy, memory efficiency, and reliability.

## 10. Conclusion

This project demonstrates an end-to-end distributed observability pipeline for AI gateway infrastructure.

By combining event-driven ingestion, distributed stream processing, probabilistic analytics, and managed persistence, the platform provides a practical demonstration of Big Data engineering principles and the architectural challenges involved in processing continuous data streams.

## 11. Running the Full Pipeline (Docker Compose)

Prerequisites: Docker with Compose v2, and a `.env` file in the project root
(copy `.env.example` and fill in your MongoDB Atlas values — never commit `.env`).

Start everything with a single command:

```bash
docker compose up --build
```

This builds the application assembly JAR (`ai-gateway-observability.jar`) in a
multi-stage Dockerfile based on the Spark 4.3.0 / Java 21 runtime image, then starts:

1. `kafka` — single-node KRaft broker (host port 29092);
2. `topic-init` — one-shot job that creates the `ai-gateway-events` topic
   (the broker has topic auto-creation disabled) and exits;
3. `spark-master` / `spark-worker` — Spark cluster daemons;
4. `streaming-app` — submits `GatewayStreamingApp` to the cluster
   (Spark UI inside the container on port 4040);
5. `producer` — the existing `GatewayProducer`, publishing 100 events/sec;
6. `frontend` — the Next.js dashboard on http://localhost:3000, reading the
   same Atlas database (login: `demo@ai-gateway.local` / `demo1234` by default).

Processed data is written to MongoDB Atlas (`raw_request_logs` and
`minute_usage_metrics` in the configured database). Kafka data and Spark
checkpoints persist in the `kafka_data` and `spark-checkpoints` named volumes.

On first database access, `MongoClientFactory` also ensures the query indexes
for the analytics access patterns (in addition to the `_id` indexes used by
the bulk upserts). Creation is idempotent — a no-op after the first startup:

| Collection | Index | Serves |
|---|---|---|
| `raw_request_logs` | `{tenantId: 1, timestamp: -1}` | Latest logs per tenant |
| `minute_usage_metrics` | `{tenant_id: 1, model: 1, window_start: -1}` | Per-tenant/model metrics over time windows |

Verify while it runs (in a second terminal):

```bash
docker compose ps
docker compose logs -f streaming-app producer
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic ai-gateway-events
```

Stop the stack with Ctrl+C, then remove containers/networks with:

```bash
docker compose down        # add -v to also delete Kafka data and Spark checkpoints
```

> **Troubleshooting — stale checkpoints:** if `streaming-app` fails with `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA` after pipeline code changes, reset the checkpoint volume and start again: `docker compose down && docker volume rm <project>_spark-checkpoints && docker compose up -d` (Kafka/Atlas data are preserved; only streaming state resets).

The web dashboard runs as the `frontend` Compose service (Next.js source in `frontend/`), included in the same `docker compose up --build` command. It reads the same Atlas database using `MONGO_URI`/`MONGO_DATABASE` from the root `.env` (mapped to `MONGODB_URI`/`MONGODB_DB` for the app); demo credentials default to `demo@ai-gateway.local` / `demo1234` unless `DEMO_EMAIL`/`DEMO_PASSWORD`/`AUTH_SECRET` are set in the root `.env`. Open http://localhost:3000, log in, and the dashboard counts up as Spark windows land (first windows appear a few minutes after startup, due to the 2-minute watermark).
