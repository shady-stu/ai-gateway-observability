# Design — AI Gateway Observability Frontend

Category-standard dark operations UI, played straight at the
Grafana + Linear craft bar (standing preference recorded in
`PRODUCT.md`). Restrained palette, one accent, hairline borders,
tabular data type. Tokens live in `app/globals.css` (`:root`) and are
mirrored in `.impeccable/design.json`.

## Color

| Token | Value | Use |
|---|---|---|
| `--bg` | `#0d1117` | Page ground |
| `--panel` | `#161b22` | Cards, panels, header |
| `--border` | `#30363d` | Emphasized borders (decorative) |
| `--border-soft` | `#21262d` | Panel and row rules |
| `--border-input` | `#6e7681` | Interactive boundaries (≥3:1 on panel/bg) |
| `--text` | `#e6edf3` | Primary text |
| `--muted` | `#8b949e` | Secondary text (≥4.5:1 on `--bg`) |
| `--faint` | `#7c8a99` | Captions, axis labels |
| `--accent` | `#2f81f7` | Links, chart bars, focus |
| `--accent-strong` | `#1f6feb` | Primary button ground |
| `--success` / `--warning` / `--danger` | `#3fb950` / `#d29922` / `#f85149` | Status chips, errors |

## Type

- UI stack: system sans (`-apple-system, "Segoe UI", Roboto, …`).
- Data and identifiers: `ui-monospace` stack with
  `font-variant-numeric: tabular-nums` — numbers align in tables and
  tickers. Monospace is reserved for data, never as costume.
- Scale: hero 46px/1.08 (31px small screens), section titles 27px,
  panel titles 16px, body 16px/1.55, small labels 12–13px uppercase.

## Space and shape

- Container max-width 1120px, 24px gutters.
- Panels: 10px radius, 1px soft borders, solid fills (no glass, no
  gradients, no side-accent bars).
- Buttons/inputs: 6px radius. Rhythm: tight groups, generous
  separation, more space above headings than below.

## Components

- **Buttons** — primary (accent ground, white label), secondary
  (panel ground + border). Visible `:focus-visible` ring everywhere.
- **Stat strip / stat cards** — ruled readout rows and flat panels;
  values in tabular numerals, labels uppercase muted.
- **Freshness status** — pipeline state (Live / Stale / No data) is
  derived from the newest stored window/event age, never from fetch
  success. Stale threshold: newest signal older than 3 minutes (Spark
  cadence is 1 minute). Fetch errors show red ("Data unavailable" /
  "Showing last available data"); routine polling does not announce.
  Auto-refresh (30s) can be paused; the tab pauses polling while hidden.
- **Chart** — flex bar series (one accent) of focusable minute buttons
  with a persistent readout, arrow-key navigation, a zero tick distinct
  from hatched missing slots, and a "View as table" alternative. Peak
  and coverage ("N of 60 minutes since …") are stated in the subtitle.
  Bars grow in once; the animation is removed under
  `prefers-reduced-motion`.
- **Tables** — hairline row rules, right-aligned numeric columns,
  status chips as full-border pills (never one-sided accents). Wide
  tables keep a minimum width and scroll inside a labelled, focusable
  region on narrow screens. Model sort toggles ascending/descending.
- **Models / Tenants** — Models aggregates the last 24 hours per model
  (requests, tokens, estimated cost, errors, error rate, request-weighted
  average and maximum latency); Tenants aggregates the last 60 minutes
  per tenant in the same columns so it reconciles with the stat cards.
  Both tables sort ascending/descending by their numeric headings.
- **Top endpoints / unique clients** — Count-Min Sketch estimates, badged
  "Estimated · Count-Min Sketch", shown per tenant/model latest window
  and never combined across tenants, models, or windows. The routing
  matrix carries an HLL++ estimated-unique-clients column from the same
  per-row window — a per-window estimate only, never summed. The
  tenant/model selectors scope this panel only.
- **States** — loading skeletons, error banner with retry, honest
  empty states ("No data in this range.").

## Motion

One entrance moment only (hero/chart bars settle once, exponential
ease-out). Everything honors `prefers-reduced-motion`.
