# TaskFlow Dashboard

React + TypeScript + Vite dashboard for the TaskFlow research control plane.

## Run

```bash
cd frontend
npm install
npm run dev
```

Open http://127.0.0.1:5173. The Vite dev server proxies `/api` to
`http://127.0.0.1:8081`, which is the TaskFlow API (Compose `api` service).

```bash
npm run typecheck
npm run build
```

## Real API surface

- `GET /tasks` and `GET /tasks/:id` — existing TaskFlow API.
- `GET /tasks/:id/execution` — task state + `remote_executions` binding.
- `GET /tasks/:id/report` — Markdown artifact from the shared reports volume.
- `GET /system/summary` — task/remote counts and node summary.
- `GET /system/metrics` — Prometheus proxy (targets, active, 1h outcomes,
  retries, recovery, HTTP rate).
- `POST /tasks` — creates a `deep-research` task with a unique
  `Idempotency-Key`.

The frontend does not seed or fake data. When the API, report volume, or
Prometheus is unavailable, the UI shows an explicit unavailable state.

## Design notes

The interface is a quiet research control surface, not a generic card
dashboard:

- cool grey-green work surface, deep ink sidebar, one teal signal color;
- IBM Plex Sans for UI, IBM Plex Mono for IDs and metrics, Source Serif 4 for
  the research report body;
- ledger table and border separators instead of card grids;
- a vertical execution wire in the run detail built only from real task,
  binding, remote and artifact timestamps;
- paginated run table; accessible focus states and reduced-motion support.

`scripts/verify-ui.mjs` is a Playwright smoke test that creates one real
deep-research run via the UI and verifies the report, execution ID and node.
It requires the Compose stack with the real Python node and the Vite dev
server: `node scripts/verify-ui.mjs`.

## Screenshots

Verification artifacts live in `../bench-results/frontend/`:
`overview.png`, `new-run.png`, `detail.png`, `verification.json`.
