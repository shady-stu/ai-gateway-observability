# Live Demo Runbook — AI Gateway Observability (for the presentation, 20 pts)

## Before the session (5 minutes)

1. Checkout the merged code: `git checkout main && git pull` (the one-command frontend service is on `fullReport` until its PR is merged — merge it **before** demo day so a fresh clone has everything).
2. Start **Docker Desktop** and wait until the engine is ready.
3. In the repo root, ensure `.env` exists (`cp .env.example .env`, set the real `MONGO_URI`).
4. Build ahead of time (first build takes minutes): `docker compose up --build -d`
5. Wait until `docker compose ps` shows all services up/healthy, then wait
   **~3 minutes** for the first Spark windows (2-minute watermark). Verify:
   `curl -s -b cookies http://localhost:3000/api/dashboard` shows fresh `latestWindow`.
6. Open **http://localhost:3000** in the browser and log in once
   (`demo@ai-gateway.local` / `demo1234` unless overridden in `.env`), so fonts/images are cached.

## Live script (≈4 minutes)

1. **Landing (30 s):** "Producer → Kafka → Spark → MongoDB, with live totals from
   the same Atlas DB." Point at the all-time counters + "since/latest minute" note.
2. **Login:** demo gate only (one env-configured account, httpOnly cookie).
3. **Dashboard header:** pipeline **Live/Stale is derived from stored-data age**,
   not from page-load success — this is the honesty feature.
4. **Stat cards + chart:** last-60-min requests/tokens/estimated cost/error rate;
   switch the chart Requests → Errors → Est. cost; use arrow keys on a bar to
   read a single minute (or "View as table").
5. **Models:** sort by Est. cost, then by Error rate — show cost concentration
   (expensive models dominate cost on similar request counts).
6. **Tenants:** last-60-min per tenant; note the sum reconciles with the cards above.
7. **Top endpoints:** per tenant×model latest-window CMS estimates (never merged),
   plus the per-window HLL++ unique-clients column — explicitly *not* summed.
8. **Recent requests:** expand a row (tenant, endpoint, client ID, tokens);
   filter Errors only. End on the freshest event = proof the pipeline is alive now.

## If something breaks live

- **Dashboard shows Stale / all dashes:** the pipeline is behind or down — say so
  (that is the designed behaviour), then check `docker compose ps` and
  `docker compose logs --tail=30 streaming-app producer`.
- **`STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA`:** stale checkpoints
  after code changes. Reset only streaming state (keeps Kafka/Atlas data):
  `docker compose down && docker volume rm ai-gateway-observability_spark-checkpoints && docker compose up -d`
  (then wait ~3 minutes for windows again).
- **Slow first build:** images are already built on this machine; use
  `docker compose up -d` (no `--build`) if the cache is warm.
- **Total Docker failure:** fall back to screenshots/video of this exact flow —
  never fake data live.

## Anticipated questions (honest answers)

- **"How accurate are HLL++/CMS here?"** Measured on stored data (report §4):
  0% error at demo cardinality (2 clients/tenant, 1 endpoint/model) — the bound
  (5% σ; ε=0.01) is not stressed at this scale. CMS serialized sketch = 11,276 B/group.
- **"Why not sum unique clients over the hour?"** Per-window HLL estimates cannot
  be summed into a distinct count; the UI shows per-window values only.
- **"Why is the newest minute ~3 minutes old?"** 2-minute watermark + micro-batch
  delay; freshness UI shows the actual age (Live/Stale threshold 3 min on newest signal).
- **"Why RF=1 / single broker?"** Demo deployment; production would use RF≥3.
  Exactly-once is approximated by dedup + idempotent upserts on at-least-once streaming.
- **"Is the cost real?"** Estimated from hardcoded reference token prices
  (unknown models fall back to the top chat rate) — labelled "Est. cost" everywhere.
- **"Where are the tests / batch jobs?"** Honest gaps: no `src/test` suite and no
  batch job in the repo today; validation was live runs + stored-data measurement (report §6).
