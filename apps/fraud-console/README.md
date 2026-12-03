# Lakeshore Bank fraud console (Databricks App)

The app for the real-time payment fraud detection accelerator. It generates Lakeshore Bank payments and writes each one
to Kafka. Two decision paths read the same payments:

- **DIY (default).** A Spark Real-Time Mode job on classic compute reads the topic, scores every payment in-stream and
  upserts the decision, with its reasons, into Lakebase. The app reads those decisions back.
- **Feature Views (optional add-on, `FV_ENABLED=true`).** The app also scores each payment on the route-optimized
  real-time scorer, and times the Feature Views pipelines and the online store.

## Modes

| `FV_ENABLED` | `mode` (GET /api/config) | What runs |
|---|---|---|
| `false` (default) | `diy` | Generate and produce payments. No scorer calls, no probes, no Feature Views pipelines or online store. The map, feed and KPIs show DIY decisions from Lakebase. The DIY job is warmed and turned off from the app if `DIY_JOB_ID` is set. |
| `true` | `diy+fv` | Everything above, plus scoring on the route-optimized endpoint, probes, the Feature Views pipelines and the online store. The map and KPIs show the Feature Views decisions. The **DIY vs Feature Views** tab compares both paths. |

## Tabs

- **Fraud map:** country corridor arcs for the last few seconds of payments, colored by decision (APPROVE, STEP_UP,
  DECLINE), with countries shaded by flagged volume over the last 60 s. Side panel: live decision feed (with reasons in
  DIY mode) and top risky corridors.
- **Live stream:** payment volume, risk score distribution, flagged payments and KPIs. DIY mode: decision latency p95
  (Spark), produce -> visible in Lakebase p95, and the selected customer's `customer_state`. Feature Views mode: scorer,
  Feature Serving and freshness timings. Warm up / Turn off control the DIY job (DIY mode) or the Feature Views
  pipelines (plus the DIY job when `DIY_JOB_ID` is set).
- **DIY vs Feature Views** (Feature Views mode only): payments both paths decided, matched by txn_id, with both decisions
  and probabilities side by side, the agreement rate, and each path's latency.
- **How it works:** the architecture step by step, with code cut from the notebooks and the app server by
  `# >>> how:<id>` / `# <<< how:<id>` markers (`// >>> how:<id>` in TypeScript).

## How traffic flows

1. `server/stream.ts` generates payments for real customers (one warehouse query at startup, cached): everyday spend,
   travel abroad, card testing bursts, account takeover transfers and amount spikes.
2. Each payment is produced to `KAFKA_TOPIC` (MSK IAM through the UC service credential, key = customer_id). The app is
   the producer; the payload is unchanged.
3. DIY: the Spark job decides every payment and upserts `<DIY_PG_SCHEMA>.decisions` in the DIY Lakebase project. The
   app polls rows after a keyset cursor `(decision_ts, txn_id)` while someone is using the app (`server/diy.ts`),
   keeps two minutes in memory, and matches each decision to the app's own Kafka write by txn_id to report
   produce -> visible.
4. Feature Views (add-on only): each payment is scored on `SCORER_ENDPOINT` before it is produced, and four probe
   events per second time Kafka -> Real-Time Mode -> Lakebase -> Feature Serving.

Route-optimized endpoints are queried with an OAuth token downscoped to the endpoint, minted by the query service
principal (`QUERY_SP_CLIENT_ID` / `QUERY_SP_CLIENT_SECRET` from the secret scope), against the data-plane URL from
`data_plane_info.query_info`. The endpoint is resolved on every use, never cached.

## DIY job and Lakebase

- The DIY job is a long-running Spark Real-Time Mode job on classic compute. Warm up starts a run of `DIY_JOB_ID` unless
  one is active. Turn off cancels every active run. The app never pauses the DIY Lakebase project: it scales to zero on
  its own, and the app only reads it while someone is using the app.
- The job writes two tables in `DIY_PG_SCHEMA` (default `rtm_diy`) of `DIY_DATABASE`: `decisions` (keyed by txn_id) and
  `customer_state` (keyed by customer_id). Until `decisions` exists the app shows "waiting for DIY job" rather than an
  error.
- The app's service principal needs a Postgres role with SELECT on both tables.

## Environment

| Variable | Default | Purpose |
|---|---|---|
| `FV_ENABLED` | `false` | `true` turns on the Feature Views add-on (scorer, probes, pipelines, online store, comparison tab). |
| `DIY_LAKEBASE_ENDPOINT` | unset | DIY Lakebase endpoint, e.g. `projects/rtm-fraud/branches/production/endpoints/primary`. Unset: DIY decisions are not read. |
| `DIY_DATABASE` | `databricks_postgres` | Database of the DIY project. |
| `DIY_PG_SCHEMA` | `rtm_diy` | Schema of `decisions` and `customer_state`. |
| `DIY_JOB_ID` | unset | Id of the DIY decision job. Unset: Warm up and Turn off do not manage a job. |
| `LAKEBASE_ENDPOINT` | unset | Feature Views online store (`fraudfv`). Read only with `FV_ENABLED=true`. |

The other variables (`DATABRICKS_WAREHOUSE_ID`, `CATALOG`, `SCHEMA`, `SCORER_ENDPOINT`, `FEATURE_ENDPOINT`,
`KAFKA_CONNECTION`, `KAFKA_CREDENTIAL`, `KAFKA_TOPIC`, `QUERY_SP_CLIENT_ID`, `QUERY_SP_CLIENT_SECRET`, `AUTO_OFF_IDLE_MIN`)
are unchanged. The deployed values live in the root bundle resource (`resources/fraud_console.app.yml`). See `.env.example`.

## Run locally

```bash
npm install --include=dev   # .npmrc omits dev dependencies for the app container
npm run build:server && npm run build:client
MOCK=1 npm start            # DIY-only, http://localhost:8000
MOCK=1 FV_ENABLED=true npm start   # with the Feature Views add-on and the DIY vs Feature Views tab
```

`MOCK=1` simulates Kafka, Lakebase, the DIY job, Feature Views, Feature Serving and the scorer in memory
(`server/mock.ts`). The simulated DIY job decides each payment with reasons and latencies. Every number on screen is
synthetic, and the top bar says so.

## Validate

```bash
npm run typecheck
npm run lint
npx vitest run
```

## Deploy

The root bundle owns this App (`resources/fraud_console.app.yml`). Build the client and server locally, then deploy
from the repository root:

```bash
cd apps/fraud-console
npm install --include=dev
npm run build:server
npm run build:client
cd ../..
databricks bundle deploy -t dev -p <profile> --var warehouse_id=<warehouse-id>
databricks bundle run fraud_console -t dev -p <profile> --var warehouse_id=<warehouse-id>
```

## Project structure

| Path | Purpose |
|---|---|
| `client/src/views/FraudMapView.tsx` | Fraud map (d3-geo, topojson world atlas bundled into the client) |
| `client/src/views/DashboardView.tsx` | Live stream (DIY and Feature Views layouts) |
| `client/src/views/DiyVsFvView.tsx` | DIY vs Feature Views comparison (Feature Views mode only) |
| `client/src/views/diyParts.tsx` | DIY notice, reasons, customer state panel |
| `client/src/views/HowView.tsx` | Architecture walkthrough |
| `client/src/lib/code.ts` | Code excerpts cut by marker |
| `server/server.ts` | Routes, mode switch, auth, route-optimized queries, customers query |
| `server/stream.ts` | Payment generator, produce (and score, with FV), live state, probes (FV) |
| `server/diy.ts` | DIY decisions: Lakebase reader, cursor, window, stats, customer state |
| `server/diyJob.ts` | DIY job: Warm up (run-now), Turn off (cancel), job state |
| `server/compare.ts` | DIY vs Feature Views matching and agreement |
| `server/ledger.ts` | txn_id -> Kafka ack time, for produce -> visible |
| `server/view.ts` | Map, feed and counters over a window (shared by both paths) |
| `server/pipelines.ts`, `server/power.ts` | Feature Views Warm up / Turn off, auto-off (FV only) |
| `server/pipelineTimes.ts` | Freshness from the Feature Views streaming online table (FV only) |
| `server/mock.ts` | `MOCK=1` simulation |
