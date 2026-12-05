# Lakeshore Bank fraud console: DIY · Spark Real-Time Mode (Databricks App)

The console for the DIY track of the real-time payment fraud accelerator. It generates Lakeshore Bank payments, writes
each one to Kafka (key = `customer_id`), and shows the decisions that a Spark Real-Time Mode job makes in-stream: the
job reads the topic, scores every payment and upserts the decision, with its reasons, into Lakebase. The app reads
those decisions back. The app also warms up and turns off that job.

## What it shows

- **Fraud map:** country corridor arcs for the last few seconds of payments, colored by decision (APPROVE, STEP_UP,
  DECLINE), with countries shaded by flagged volume over the last 60 s. Side panel: the live decision feed and the top
  risky corridors. Decisions come from Lakebase, with reasons.
- **Live stream:** payment volume and risk score distribution, the flagged payments with their reasons, the selected
  customer's `customer_state`, and "From payment to decision in Lakebase": each payment timed from its own `event_time`
  through the Kafka ack, the Spark decision and the Lakebase commit. Warm up, traffic and Turn off controls live here.
- **How it works:** the DIY track step by step, with the code cut from the notebooks and the app server by
  `# >>> how:<id>` / `# <<< how:<id>` markers (`// >>> how:<id>` in TypeScript). Names come from `/api/config`.

## How traffic flows

1. `server/stream.ts` generates payments for real customers (one warehouse query at startup, cached): everyday spend,
   travel abroad, card testing bursts, account takeover transfers and amount spikes.
2. Each payment gets its `event_time` as it is sent, then goes to `KAFKA_TOPIC` (MSK IAM through the Unity Catalog service
   credential, key = customer_id). The payload is the topic contract in `contracts/payment_event.schema.json` (repo root),
   which `server/payment_contract.test.ts` checks.
3. The DIY job decides every payment in-stream and upserts `<DIY_PG_SCHEMA>.decisions` in the DIY Lakebase project. The app
   polls rows after a keyset cursor `(commit_ts, txn_id)` while someone is using the app (`server/diy.ts`), keeps two
   minutes in memory, and matches each decision to the app's own Kafka write by txn_id to report produce -> visible.

## DIY job and Lakebase

- The DIY job is a long-running Spark Real-Time Mode job on classic compute (`DIY_JOB_ID`). Warm up starts a run unless one
  is active. Turn off cancels every active run. Traffic starts only once the scoring service's heartbeat (`service_status`)
  is newer than the run, so the first payments are not missed.
- Auto-off: after `AUTO_OFF_IDLE_MIN` minutes with no user action (and no live traffic) the app turns the job off. The
  Keep on banner in the browser shows the countdown.
- The app never pauses the DIY Lakebase project. It scales to zero on its own, and the app reads it only while someone is
  using the app.
- The job writes two tables in `DIY_PG_SCHEMA` (default `rtm_diy`) of `DIY_DATABASE`: `decisions` (keyed by txn_id) and
  `customer_state` (keyed by customer_id). Until `decisions` exists the app shows "waiting" rather than an error.
- The app's service principal needs a Postgres role with SELECT on both tables.

## Environment

| Variable | Default | Purpose |
|---|---|---|
| `DATABRICKS_WAREHOUSE_ID` | | SQL warehouse for the customers query. |
| `CATALOG`, `SCHEMA` | `fins_industry_solutions`, `fraud` | The accelerator's catalog and schema. |
| `KAFKA_CONNECTION`, `KAFKA_CREDENTIAL` | `msk_kafka`, `msk_kafka` | Unity Catalog Kafka connection and its service credential. |
| `KAFKA_TOPIC` | `fins-payment-events` | The payments topic. |
| `DIY_LAKEBASE_ENDPOINT` | unset | DIY Lakebase endpoint, e.g. `projects/rtm-fraud/branches/production/endpoints/primary`. Without it the decisions are not read. |
| `DIY_DATABASE` | `databricks_postgres` | Database of the DIY project. |
| `DIY_PG_SCHEMA` | `rtm_diy` | Schema of `decisions` and `customer_state`. |
| `DIY_JOB_ID` | unset | Id of the DIY decision job. Unset: Warm up and Turn off do not manage a job. |
| `FILES_PATH` | unset | Workspace folder of the synced repo, for the "Open in workspace" links on How it works. |
| `AUTO_OFF_IDLE_MIN` | `20` | Turn the DIY job off after this many idle minutes (0 = never). |
| `MOCK` | unset | `1` simulates Kafka, Lakebase and the DIY job in memory (every number on screen is synthetic). |
| `MOCK_DIY_START_S` | `25` | MOCK only: seconds from a run's start to its simulated ready heartbeat. |

The deployed values live in the bundle's App resource (`diy/resources/diy_console.app.yml`). See `.env.example` for local
development.

## Run locally

```bash
npm install --include=dev   # .npmrc omits dev dependencies for the app container
npm run build:server && npm run build:client
MOCK=1 npm start            # http://localhost:8000 (DATABRICKS_APP_PORT / PORT to change it)
```

Against a workspace, set `DATABRICKS_HOST`, `DATABRICKS_CONFIG_PROFILE` (or the client credentials) and the variables above,
without `MOCK`.

## Validate

```bash
npm run typecheck
npm run lint
npx vitest run
```

`server/server.routes.test.ts` starts the server in MOCK mode and checks the DIY routes, and that the Feature Views
routes are gone.

## Deploy

The DIY bundle (`diy/databricks.yml`) owns this App (`diy/resources/diy_console.app.yml`, `source_code_path: ../app`).
Build the server and the client here first, then deploy the bundle from `diy/` with your profile.

## Project structure

| Path | Purpose |
|---|---|
| `client/src/App.tsx` | Shell, tabs (Fraud map, Live stream, How it works), auto-off banner |
| `client/src/views/FraudMapView.tsx` | Fraud map (d3-geo, topojson world atlas bundled into the client) |
| `client/src/views/DashboardView.tsx` | Live stream: Warm up, traffic, KPIs, charts, flagged payments, customer state |
| `client/src/views/DiyLandingPanel.tsx`, `StagedLatencyPanel.tsx` | "From payment to decision in Lakebase" panel |
| `client/src/views/diyParts.tsx` | DIY notice, reasons, customer state panel |
| `client/src/views/HowView.tsx` | How it works walkthrough |
| `client/src/lib/howModel.ts` | How it works layout and steps (names from `/api/config`) |
| `client/src/lib/code.ts` | Code excerpts cut by marker, with repo-root paths for the workspace links |
| `server/server.ts` | Routes, workspace REST with 429/503 retries, customers query, MOCK server |
| `server/stream.ts` | Payment generator, event_time stamp, Kafka producer, traffic |
| `server/diy.ts` | DIY decisions: Lakebase reader, cursor, window, stats, customer state |
| `server/diyJob.ts` | DIY job control: Warm up, Turn off, heartbeat readiness, auto-off |
| `server/mock.ts` | MOCK simulation of Kafka, the DIY job and its Jobs API |
| `server/view.ts`, `server/ledger.ts` | Window aggregates for the map and feed; produced-payment ledger |
| `server/vendor/kafka.ts` | kafkajs and the MSK IAM signer, bundled into `dist/vendor/kafka.js` |
