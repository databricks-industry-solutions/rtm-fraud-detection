# Track A: DIY Real-Time Mode

Score every payment **in-stream** with Spark Structured Streaming **Real-Time Mode** on classic compute. You own the
stateful logic, the rules and the model; Databricks manages the Lakebase streaming sink.

![DIY architecture](../images/diy_architecture.gif)

## Architecture

```
payments (contracts/payment_event.schema.json, key = customer_id) ──► Kafka (UC connection + service credential)
   │
   ▼  Spark Real-Time Mode, classic compute (DBR 19.x)
read_payments()  →  transformWithState per customer                 →  rules (explainable)  →  model (Python UDF)
                    5m velocity · 10m spend · 30d amount profile          APPROVE / STEP_UP / DECLINE + reasons
                    · destinations seen (TTL; seeded from history)
   │
   ▼  managed Lakebase streaming sink (format("postgresql"), upsertkey, merge strategy)
rtm_diy.decisions (commit_ts) · rtm_diy.customer_state           →  DIY fraud console (app/)
```

Offline: `payment_history` → batch replica of the streaming state features → model trained, cost-based thresholds,
registered `@champion` in Unity Catalog (`02_ml_lakebase`).

## What it demonstrates

- **Real-Time Mode:** `trigger(realTime=...)`, continuous processing with checkpoints every N minutes.
- **`transformWithState`:** per-customer List, Value and Map state with TTL. **Score before update**: features describe
  the customer before the current payment. **Initial state** seeds profiles from history (the DIY backfill).
- **Explainable rules** (`01_rules_kafka`), then a **model** (`02_ml_lakebase`) that clears the legit look-alikes the
  rules flag, such as in-app micro-payment bursts and family remittances.
- **Managed Lakebase streaming sink** (`writeStream.format("postgresql")`, `upsertkey`, DBR 19 merge strategies): no
  credential handling, no token TTL, out-of-order safe state rows.
- **A long-running scoring service** (`03_scoring_service`) that the DIY console starts and stops, with a ready
  heartbeat so the console knows when the stream is live.

## Contents

| Path | Purpose |
|---|---|
| `notebooks/01_rules_kafka.py` | Kafka → state → rules → Kafka decision topics |
| `notebooks/02_ml_lakebase.py` | Train, register `@champion`, score in-stream, managed Lakebase sink |
| `notebooks/03_scoring_service.py` | Long-running scoring service (Warm up / Turn off from the console) |
| `notebooks/resources/rtm_fraud_core.py` | Core: payment schema, `CustomerStateProcessor`, rules, model features |
| `notebooks/resources/00_*.py` | Config (Kafka, Lakebase, latency tuning), reference data, generator, training history |
| `pipelines/serverless_rtm.py` | Serverless Lakeflow pipeline variant (Real-Time Mode, Kafka sink) |
| `app/` | DIY fraud console (Databricks App: AppKit, React + Express) |
| `resources/` | Bundle resources: jobs, scoring service, serverless pipeline, console |
| `databricks.yml` | This track's bundle (`rtm-fraud-diy`) |

## Prerequisites

- A Unity Catalog workspace with **classic compute** (Real-Time Mode in notebooks and jobs runs on classic).
- A Kafka cluster with a Unity Catalog **Kafka connection** and **service credential** (the code uses Amazon MSK + IAM).
- **Network reachability from classic compute to the brokers:** same or peered VPC, or a security-group rule for the
  workspace's classic egress IP on public MSK.
- Permission to create a Lakebase project (`lakebase_project`, created if missing; scales to zero).
- Databricks CLI v0.270+. No SQL warehouse: the console reads its customer pool from `console_customers.json` in the
  `artifacts` volume, which `00_reference_data` writes (`warehouse_id` is an optional fallback).

Cluster settings (the bundle jobs set them for you):

| Setting | Value |
|---|---|
| Runtime | **DBR 19.x** (Kinesis polling, sink merge strategies) |
| Access mode | Dedicated · Photon off · autoscaling off |
| Spark conf | `spark.databricks.streaming.realTimeMode.enabled true` |
| Size | Task slots ≥ Σ over running queries of (source partitions + shuffle partitions): `01_rules_kafka` = 3 × (2 + 4) = 18 → 6 × i3.xlarge |

## Deploy and run

```bash
cd diy
databricks bundle deploy -t dev -p <profile> \
  --var catalog=<catalog> --var schema=<schema> \
  --var kafka_connection=<uc-kafka-connection> --var service_credential=<uc-service-credential>

databricks bundle run rtm_fraud_diy -t dev -p <profile> --var ...      # quick start -> 01 -> 02 (trains the model)

../scripts/deploy_app.sh diy -t dev -p <profile> --var ...   # build + deploy the console
uv run --with "databricks-sdk>=0.70" --with "psycopg[binary]" ../scripts/grant_app_access.py --profile <profile> \
  --app-name <app> --catalog <catalog> --schema <schema> --kafka-connection <conn> --service-credential <cred> \
  --lakebase-project rtm-fraud --job-id <rtm_fraud_diy_service job id>
```

In the console, **Warm up** starts the scoring service (about 5–8 minutes for the cluster, model and state seed), then
**Start traffic**. **Turn off** cancels the service. For a first run you can also open the notebooks and run them cell
by cell on a cluster with the settings above. Serverless variant: `databricks bundle run rtm_fraud_serverless` (stop it
when done).

## Measured latency

Dev workspace, DBR 19.x, MSK in the same region. Your numbers depend on network distance, partitions, operators and
cluster size.

| Path | p50 | p90 | p99 / max |
|---|---|---|---|
| RTM Kafka → Kafka (stateless) | 6 ms | 12 ms | 234 ms p99 |
| RTM stateful → managed Lakebase sink | 87 ms | 117 ms | 138 ms max |
| **Full DIY path**, event → decision committed in Lakebase (live console traffic, 20 payments/s) | **54 ms** | **77 ms** | **111 ms** |

Tuning that mattered (set in `notebooks/resources/00_config.py`):
- sink `batchinterval` 100 ms → 10 ms took the commit step from 154 to 16 ms p50;
- Python `transformWithState` input batching 50 → 5 ms took in-stream scoring from 190 to 59 ms p50.

## Real-Time Mode gotchas (all handled here)

- **Every query holds slots for all its stages, batch queries included.** Do batch Spark work (reference loads,
  history, label writes) before starting RTM queries or after stopping them, or new queries fail with
  `CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT`. Give demo notebooks that leave a `display()` query running their own cluster.
- **Keep scan stages out of the RTM plan.** Collect small reference data into a local relation and `coalesce(1)` it:
  `createDataFrame` over many rows is parallelized across all cluster cores, which adds a stage that wide.
- **Keep UDF closures small.** Load the model once per Python worker from a UC Volume (`load_model_cached`).
- **Use row-at-a-time Python UDFs for scoring.** Pandas UDFs (including `mlflow.pyfunc.spark_udf`) perform poorly at
  RTM's per-record batch size.
- **`current_timestamp()` is fixed for the whole long-running batch.** Use a per-row UDF (`wallclock_ts`) and let
  Lakebase stamp `commit_ts DEFAULT clock_timestamp()`.
- **One checkpoint per Kafka source.** Reusing a checkpoint after pointing the job at another cluster (even with the same
  topic name) fails with `OffsetOutOfRangeException`; `03_scoring_service` keys its checkpoint by connection and topic.
- **Seed state on a new checkpoint** with `transformWithState(initialState=...)`, or every customer starts cold.

## Key variables

| Variable | Default | Meaning |
|---|---|---|
| `catalog` / `schema` | `fins_industry_solutions` / `rtm_fraud_<user>` | Unity Catalog assets |
| `kafka_connection` / `service_credential` | `msk_kafka` | UC Kafka connection and its credential |
| `kafka_topic` | `rtm-fraud-payments-<user>` | Payments topic |
| `lakebase_project` | `rtm-fraud` | Lakebase project for the managed sink |
| `warehouse_id` | (empty) | Optional SQL warehouse, only used if the customer pool file is missing |
| `app_name` | `rtm-fraud-diy-<user>` (prod: `rtm-fraud-diy-console`) | Console app name |
| `spark_version` / `node_type_id` / `num_workers` | `19.x-scala2.13` / `i3.xlarge` / `6` | Classic RTM cluster |

## Preview features

- **Lakebase streaming sink** (`format("postgresql")`): Public Preview. RealTime and ProcessingTime triggers run on
  classic compute only; the sink is not supported inside Lakeflow pipelines (hence the serverless variant writes to Kafka).

## Cost

Classic RTM cluster for the jobs and the scoring service (fixed size, on demand; stop it when idle), the Lakebase project
(scales to zero), the Kafka cluster, and the console app.
