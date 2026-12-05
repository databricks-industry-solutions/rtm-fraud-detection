# Lakeshore Bank fraud console: Feature Views (Databricks App)

The console for the Feature Views and Model Serving track of the real-time payment fraud accelerator
(`rtm-fraud-fv-console`). It generates Lakeshore Bank payments, scores each one on the route-optimized real-time scorer
before it is written to Kafka, and times the Feature Views pipelines and the online store.

**Original author: Tian Tan**, who owns the console. This app is her fraud console with the Feature Views track only,
plus the improvements listed below.

## What it shows

- **Fraud map:** country corridor arcs for the last few seconds of payments, colored by decision (APPROVE, STEP_UP,
  DECLINE), with countries shaded by flagged volume over the last 60 s. Side panel: live decision feed and top risky
  corridors.
- **Live stream:** payment volume, risk score distribution, scorer and Feature Serving latency, freshness per probe
  event, the flagged payments table, and "From payment to servable feature" (event -> Kafka ack -> Real-Time Mode commit
  in Lakebase -> first Feature Serving read). Warm up and Turn off control the Feature Views pipelines and the online store.
- **How it works:** the architecture step by step. Each box shows the real code cut from the notebooks and the console
  server by `# >>> how:<id>` / `// >>> how:<id>` markers, with an "Open in workspace" link. Names come from `/api/config`.

## How traffic flows

1. `server/stream.ts` generates payments for real customers (one warehouse query at startup, cached): everyday spend,
   travel abroad, card testing bursts, account takeover transfers and amount spikes.
2. Each payment is scored on `SCORER_ENDPOINT` with the request-time fields only. Then it is produced to `KAFKA_TOPIC`
   (MSK IAM through the UC service credential, key = customer_id), so the payment updates the streaming features after
   it was decided.
3. Four probe events per second on fresh keys time Kafka -> Real-Time Mode -> the online store -> Feature Serving.
4. Route-optimized endpoints are queried with an OAuth token downscoped to the endpoint. It is minted by the query service
   principal when `QUERY_SP_CLIENT_ID` / `QUERY_SP_CLIENT_SECRET` are set, otherwise by the app's own service principal
   (`server/server.ts`, `mintQueryToken`). The endpoint is resolved on every use, never cached.

## Improvements over the original console

- Route-optimized queries use the app's own service principal when no dedicated query SP is configured. A configured
  query SP still wins.
- Every name the UI shows (topic, endpoints, online store, catalog and schema) comes from `GET /api/config`. Nothing
  is hardcoded in the client.
- `event_time` is stamped when the payment is sent, after scoring, so the scorer round trip does not count as Kafka time.
- Workspace REST calls retry 429 and 503 with backoff, honoring `Retry-After`. The batch catch-up after Warm up waits
  until the Real-Time Mode pipelines have settled, is retried after a failure, and its job lookup is cached for 5 minutes
  (`server/power.ts`).

## Deployment

The bundle is `feature_views/databricks.yml` (its sync root is the repo root), and the app resource is
`feature_views/resources/fv_console.app.yml`, which sets the env vars listed below. From the repository root:

```bash
scripts/deploy_app.sh feature_views -t dev -p <profile> --var warehouse_id=<warehouse-id>
```

The script builds the app, then deploys it with the command and env from the bundle. The app's service principal needs
CAN_QUERY on the scorer and Feature Serving endpoints (the bundle's `serving_endpoint` resources). Run Part 2's
`fraud_end_to_end` before the first deploy, since the console needs those endpoints to exist.

## Environment

| Variable | Default | Purpose |
|---|---|---|
| `DATABRICKS_WAREHOUSE_ID` | (bundle: `sql-warehouse`) | SQL warehouse that loads the customers for the payment generator. |
| `CATALOG`, `SCHEMA` | `fins_industry_solutions`, `fraud` | Catalog and schema of the accelerator's tables and feature tables. |
| `KAFKA_CONNECTION`, `KAFKA_CREDENTIAL` | `msk_kafka`, `msk_kafka` | Unity Catalog Kafka connection and its service credential (MSK IAM). |
| `KAFKA_TOPIC` | `fins-payment-events` | Topic the payments are produced to (key = customer_id). |
| `SCORER_ENDPOINT` | `fraud-scorer-realtime` | Route-optimized real-time scorer. Every payment is scored on it before it is produced. |
| `FEATURE_ENDPOINT` | `fraud-customer-features` | Feature Serving endpoint over the customer FeatureSpec (used to time event -> servable). |
| `LAKEBASE_ENDPOINT` | unset | Online store endpoint, `projects/<project>/branches/production/endpoints/primary`. Enables the commit timestamps and the online store controls. |
| `QUERY_SP_CLIENT_ID`, `QUERY_SP_CLIENT_SECRET` | unset | Optional dedicated query service principal for the route-optimized endpoints. Unset: the app's own service principal. |
| `FILES_PATH` | unset | Workspace folder of the bundle's files, for the "Open in workspace" links on How it works. |
| `AUTO_OFF_IDLE_MIN` | `20` | Turn the live pipelines off after this many idle minutes (`0` = never). |
| `MOCK` | unset | `MOCK=1` runs the whole UI with no workspace (every number is synthetic). |

The deployed values live in `feature_views/resources/fv_console.app.yml`. See `.env.example`.

## Run locally

```bash
npm install --include=dev   # .npmrc omits dev dependencies for the app container
npm run build:server && npm run build:client
MOCK=1 npm start            # http://localhost:8000, no workspace needed
```

Against a workspace, set `DATABRICKS_HOST`, `DATABRICKS_CONFIG_PROFILE` (a logged-in CLI profile) and the variables above.

## Validate

```bash
npm run typecheck
npm run lint
npx vitest run
```

The tests cover the stream, the pipelines, power, the scorer parsing, the server routes in MOCK mode, the payment contract
(`server/payment_event.contract.test.ts` checks the generator against `contracts/payment_event.schema.json`), and the How
it works model and excerpts (`client/src/lib/*.test.ts`).

## Project structure

| Path | Purpose |
|---|---|
| `client/src/views/FraudMapView.tsx` | Fraud map (d3-geo, topojson world atlas bundled into the client) |
| `client/src/views/DashboardView.tsx` | Live stream |
| `client/src/views/LandingPanel.tsx`, `StagedLatencyPanel.tsx` | "From payment to servable feature" panel |
| `client/src/views/HowView.tsx` | Architecture walkthrough |
| `client/src/lib/howModel.ts` | How it works layout and steps |
| `client/src/lib/code.ts` | Code excerpts cut by marker, with repo-root paths |
| `server/server.ts` | Routes, auth, route-optimized queries, customers query |
| `server/stream.ts` | Payment generator, scoring, produce, live state, probes |
| `server/pipelines.ts`, `server/power.ts`, `server/pipelineTimes.ts` | Feature Views Warm up / Turn off, auto-off, freshness from the streaming online table |
| `server/view.ts` | Map, feed and counters over the window |
| `server/mock.ts` | `MOCK=1` simulation |
