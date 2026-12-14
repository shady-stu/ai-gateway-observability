# AI Gateway Observability — Web Frontend

## Product truth

A simple web front for the existing AI Gateway Observability pipeline
(Scala producer → Kafka topic `gateway-events` → Spark Structured
Streaming → MongoDB Atlas). The pipeline already runs and persists to
`raw_request_logs` and `minute_usage_metrics`; this site only presents it.

## Audience and scene

- Primary: examiners / classmates / colleagues watching a live project
  presentation. The presenter shares their screen, opens the landing page,
  then logs in and shows the dashboard moving with real data.
- Secondary: the project team checking the pipeline islands of data.

## Jobs

1. Landing (one screen): explain the concept in under 30 seconds —
   synthetic AI-gateway events flow producer → Kafka → Spark → MongoDB —
   and funnel to the dashboard. Show live totals from MongoDB when
   available, so the page proves itself instead of claiming.
2. Login (demo scope, by explicit request): a single env-configured demo
   account (`DEMO_EMAIL` / `DEMO_PASSWORD`) with an httpOnly signed
   cookie. No registration, no user collection, no password hashing
   store — simplest possible gate, clearly demo-only.
3. Dashboard: prove the pipeline is alive from MongoDB only:
   stat cards (requests, tokens, cost, error rate over the recent
   window), the last-hour requests series, per-model aggregates, and the
   most recent raw request logs.

## Constraints

- Next.js (App Router, JavaScript), runtime dependencies limited to
  `next`, `react`, `react-dom`, `mongodb`. No chart library, no CSS
  framework — hand-authored CSS.
- Read-only MongoDB access from the web app; same database the pipeline
  writes (`MONGODB_DB`, default `ai_gateway`). Connection string and
  secrets only in `.env.local` (git-ignored), never in code.
- Landing and login stay simple and fast; the dashboard is the proof.
- UI language: English (technical/demo audience).

## Success

Within one minute of `npm run dev`, a viewer can go landing → login →
dashboard and see current-minute numbers that match MongoDB, with no
static screenshot anywhere in the story.

## Brand commitment

Standing exit taken: the category standard, played straight, at the
craft level of Grafana + Linear — dense, precise, dark operations
tooling. Convention here is a deliberate commitment, not a default.
