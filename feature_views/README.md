# Track B: Feature Views + Model Serving

Define fraud features once with **Feature Views**. Databricks runs the streaming feature pipelines in **Real-Time Mode**
on serverless, keeps them in a **Lakebase online store**, builds point-in-time training sets, and serves a
**route-optimized scorer** that looks the features up at request time. You own the feature definitions and the model.

![Feature Views architecture](../images/fv_architecture.gif)

*Track owner: Tian Tan. Adapted from her Feature Views fraud detection accelerator (Parts 1 and 2).*

## Architecture

```
Delta transactions, fraud_reports ─► batch Feature Views (sliding windows) ───────────────────────┐
                                                                                                   ▼
Console payment generator ─► score ─► Kafka (contracts/payment_event.schema.json) ─► Stream ingestion
                             │                                         ─► Real-Time Mode feature pipelines ─► Lakebase online store
                             │                                            (Rolling 5m / 10m, Sawtooth 30d)          │
                             └──────── FeatureSpec + CustomUDF (amount_deviation) ─► route-optimized scorer ◄──────┘
                                                                                     APPROVE / STEP_UP / DECLINE
```

The console scores each payment on the route-optimized scorer **before** producing it to Kafka, so every decision uses
the customer's features as they stood before that payment; the payment then updates the streaming features.

## What it demonstrates

- **Batch Feature Views** on Delta with sliding windows (`part1_batch/02`, `03`).
- **Point-in-time training** with `create_training_set(features=...)`, out-of-time split, Optuna, thresholds chosen on
  dollar loss (`part1_batch/04`); Champion / Challenger promotion gates (`05`).
- **Streaming Feature Views in Real-Time Mode:** a Kafka Stream with Rolling and Sawtooth windows, and
  `StreamBackfillSource` so 30-day features work on day one (`part2_realtime/08`).
- **On-demand CustomUDF features** (`amount_deviation`, `has_amount_history`, `is_cross_border`) (`08b`).
- **Route-optimized Model Serving and Feature Serving** endpoints (`06`, `09`, `10`).
- **A live console** (`app/`): fraud map, scorer and Feature Serving p95, data freshness, and a
  "payment → servable feature" breakdown.

## Contents

| Path | Purpose |
|---|---|
| `notebooks/part1_batch/00–06` | Setup, synthetic data (about 5M payments, 120 days), batch features, materialization, training, promotion, endpoints |
| `notebooks/part2_realtime/07–10, 08b` | Kafka topic and producer, streaming features, UDF features, real-time scorer, Feature Serving |
| `notebooks/common/` | `feature_catalog` (single source of names and helpers), `ro_query` (route-optimized queries) |
| `notebooks/benchmark/` | Serving latency and feature freshness |
| `app/` | Feature Views fraud console (Databricks App: AppKit, React + Express) |
| `resources/` | Bundle resources: Part 1, Part 2, end-to-end jobs, console |
| `databricks.yml` | This track's bundle (`rtm-fraud-feature-views`) |

## Prerequisites

- A Unity Catalog workspace with **serverless** compute, and a catalog on **standard storage** (streaming Feature Views
  do not support default storage).
- A Kafka cluster with a Unity Catalog **Kafka connection** and **service credential** (the code uses Amazon MSK + IAM);
  serverless must reach the brokers.
- Permission to create a Lakebase online store, serving endpoints and Databricks Apps; a SQL warehouse (`warehouse_id`).
- Optional: a dedicated query service principal in secret scope `query_sp_scope` (`sp_client_id`, `sp_client_secret`)
  for route-optimized queries from notebooks and the serving benchmark. Without it those steps are skipped, and the
  console mints its endpoint tokens with its own service principal.

## Deploy and run

```bash
cd feature_views
databricks bundle deploy -t dev -p <profile> --var warehouse_id=<id> \
  --var catalog=<catalog> --var schema=<schema> \
  --var kafka_connection=<uc-kafka-connection> --var service_credential=<uc-service-credential>

databricks bundle run fraud_end_to_end -t dev -p <profile> --var ...    # Part 1 then Part 2 (about 1-2 hours)

../scripts/deploy_app.sh feature_views -t dev -p <profile> --var warehouse_id=<id> --var ...  # console
```

The console needs the Part 2 endpoints, so deploy it after `fraud_end_to_end`. Then rerun Part 2's `kafka_topic` and
`sawtooth_features` tasks: both are idempotent and grant the app's service principal what it needs (credential access,
pipelines, online store). In the console, **Warm up** starts the streaming pipelines (under a minute when warm), then
**Start traffic**; **Turn off** (or 20 idle minutes) stops them.

### Shared FE demo workspaces (cleanup policy)

Shared Field Engineering workspaces such as e2-demo-field-eng run a nightly cleanup
([go/fe-workspace-policy](https://docs.google.com/document/d/1Gwi-qxlsbchvJJ2E_N4ImoUYNDQ-AqMbcPn455M9nTg)) that
breaks this demo between sessions unless the resources are tagged or exempted:

| Resource | Cleanup rule | What keeps it |
|---|---|---|
| SQL warehouse (`warehouse_id`) | Deleted after 24 hours with no queries, whatever its tags | A warehouse with a cleanup exception, or a shared one that is never deleted |
| Serving endpoints | Deleted 14 days after creation without a `RemoveAfter` tag | `RemoveAfter` from `remove_after`, added on create and, since this change, on re-runs |
| Jobs and pipelines | Untagged jobs deleted after 30 days | `RemoveAfter` preset in `databricks.yml` |
| Databricks App | Stopped 3 days after its last update, deleted after 7 days stopped | A cleanup exception on the app URL |
| Lakebase online store project | Deleted 30 days after creation, whatever its tags | A cleanup exception on the project ID |

Exceptions are pull requests to the `*_exceptions.json` files in the internal `databricks-field-eng/fe-infra-management`
repo. A deleted warehouse shows in the console as `SQL 404` on the customers query, and **Start traffic** fails with
"No customers to generate payments for". Point the app at a live warehouse (redeploy with `--var warehouse_id=<id>`)
and restart it.

The e2-demo-field-eng `prod` deployment uses warehouse `rtm-fraud-console` (`ba112d5417da218c`), so pass
`--var warehouse_id=ba112d5417da218c` on its deploys. Its predecessor was deleted on 2026-12-11.

## Measured latency

Dev workspace, serverless, live console traffic at 20 payments/s:

| Path | p50 | p95 |
|---|---|---|
| Scorer round trip (route-optimized) | 34 ms | 47 ms |
| Data freshness: event → feature committed in the online store | | 57–64 ms |
| Event → first Feature Serving read that returns it (servable) | | about 300 ms |

## Gotchas

- **One online store.** Batch and streaming features must share it: route-optimized serving cannot look up features
  across stores.
- **Start the Stream before producing.** Ingestion and Real-Time Mode pipelines start at the latest offset; Part 2
  creates the topic, waits until every pipeline is RUNNING, then produces.
- **History backfill runs on its own schedule.** If the Stream's managed backfill job is not visible to you, `07`
  (mode `replay`) waits for its hourly run instead of triggering it (up to `backfill_wait_min`, default 90).
- **Route-optimized endpoints need a downscoped OAuth token** minted by a service principal with `CAN_QUERY`: a
  dedicated query service principal, or the console's own.

## Key variables

| Variable | Default | Meaning |
|---|---|---|
| `catalog` / `schema` | `fins_industry_solutions` / `rtm_fraud_<user>` | Unity Catalog assets (standard storage) |
| `kafka_connection` / `service_credential` | `msk_kafka` | UC Kafka connection and its credential |
| `kafka_topic` | `rtm-fraud-payments-<user>` | Payments topic |
| `online_store_name` | `rtmfraudfv` | Lakebase online store |
| `scorer_online_endpoint` / `scorer_realtime_endpoint` | `rtm-fraud-fv-scorer-online` / `-realtime` | Part 1 / Part 2 scorers |
| `feature_serving_endpoint` | `rtm-fraud-fv-customer-features` | Feature Serving endpoint |
| `query_sp_scope` | `rtm_fraud_fv` | Optional dedicated query service principal |
| `warehouse_id` | (required) | SQL warehouse for the console |
| `app_name` | `rtm-fraud-fv-<user>` (prod: `rtm-fraud-fv-console`) | Console app name |

## Preview features

Feature Views streams and `SawtoothWindow`: Preview.

## Cost

Real-Time Mode feature pipelines and the Kafka ingestion pipeline (stopped by Turn off or 20 idle minutes), Model Serving
and Feature Serving endpoints (Small, scale to zero), the Lakebase online store, the Kafka cluster, and the console app.
