# AI Gateway Observability — Web Frontend

A simple Next.js front end for the [AI Gateway Observability pipeline](https://github.com/shady-stu/ai-gateway-observability):

- **Landing page** (`/`) — what the pipeline is, with live totals read
  from MongoDB Atlas.
- **Login** (`/login`) — simplest possible demo gate: one env-configured
  account + httpOnly signed cookie. No registration, no user store.
- **Dashboard** (`/dashboard`) — protected; shows live numbers from the
  same Atlas database the Spark pipeline writes to: last-hour totals,
  requests-per-minute series, per-model aggregates (24h), and the most
  recent raw request logs.

Backend here is Next.js API routes (`app/api/*`) backed by server-only
code in `lib/` (`mongodb.js`, `auth.js`, `queries.js`). The web app only
**reads** MongoDB — the Scala producer and Spark jobs remain the only
writers.

## Run it

```bash
cp .env.local.example .env.local   # fill MONGODB_URI with the pipeline's Atlas URI
npm install
npm run dev                        # http://localhost:3000
```

Demo login (defaults in `.env.local.example` — change them):

- Email: `demo@ai-gateway.local`
- Password: `demo1234` (or your `DEMO_PASSWORD` value)

Then open http://localhost:3000, log in, and open the dashboard.

## Environment variables

| Variable | Purpose |
|---|---|
| `MONGODB_URI` | Atlas connection string (same DB as the Spark pipeline) |
| `MONGODB_DB` | Database name (default `ai_gateway`) |
| `DEMO_EMAIL` | Demo login email |
| `DEMO_PASSWORD` | Demo login password — demo only, change it |
| `AUTH_SECRET` | HMAC key for the session cookie (`openssl rand -hex 32`) |

Never commit `.env.local`.

## Production build

```bash
npm run build
npm run start
```

## Design

Category-standard dark operations UI (Grafana/Linear craft bar),
documented in `DESIGN.md`. Product truth lives in `PRODUCT.md`.
