# Databricks Real-Time Mode Solution Accelerator: Fraud Detection

[![Databricks](https://img.shields.io/badge/Databricks-Solution_Accelerator-FF3621?style=for-the-badge&logo=databricks)](https://databricks.com)
[![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-Enabled-00A1C9?style=for-the-badge)](https://docs.databricks.com/en/data-governance/unity-catalog/index.html)
[![Real-Time Mode](https://img.shields.io/badge/Real--Time_Mode-Sub_300ms-00C851?style=for-the-badge)](https://docs.databricks.com/aws/en/structured-streaming/real-time.html)

Score every payment **before it settles** with Spark Structured Streaming **Real-Time Mode** (RTM): sub-300 ms end
to end, the same Spark APIs you already use, and no separate streaming engine.

The accelerator gives you **options** rather than one prescribed stack:

| Track | What you own | What Databricks manages | Compute |
|---|---|---|---|
| **DIY (core, default)** | Stateful logic (`transformWithState`), rules and model scoring in-stream | Lakebase sink (credentials, upserts, retries) | Classic, Real-Time Mode |
| **DIY, serverless variant** | The same state and rules | Pipeline infrastructure | Serverless Lakeflow pipeline, Real-Time Mode |
| **Feature Views add-on (optional)** | Feature definitions | Streaming feature pipelines (Real-Time Mode), online store, point-in-time training, Model Serving | Serverless |

All tracks read **the same payment stream** with the same event schema, so you can run DIY alone, or run DIY and the
Feature Views add-on side by side on identical traffic and compare them in the fraud console.

All data is synthetic.

## Architecture

```
 payments (key = customer_id) ──► Kafka (UC connection + service credential)
                                      │
   DIY core: Real-Time Mode on classic compute (DBR 19.x)          Feature Views add-on (optional, serverless)
   parse → transformWithState per customer                         Stream → Rolling 5m / 10m + Sawtooth 30d
     (5m velocity, 10m spend, 30d amount profile,                  (RTM pipelines) + batch + on-demand features
      destinations seen; TTL; seeded from history)                  → Lakebase online store
   → rules (explainable) → model (UDF) → APPROVE / STEP_UP / DECLINE → route-optimized Model Serving scorer
   → MANAGED LAKEBASE SINK: rtm_diy.decisions, rtm_diy.customer_state
   → Kafka decision topics
                                      ▼
            Fraud console (Databricks App): live decisions, reasons, latency; DIY vs Feature Views
```

### What the DIY track demonstrates

- **Real-Time Mode:** `trigger(realTime=...)`, with continuous processing and checkpoints every N minutes.
- **`transformWithState`:** per-customer List, Value and Map state with TTL. **Score before update**: features describe
  the customer before the current payment. **Initial state** seeds profiles from history (the DIY equivalent of a backfill).
- **Explainable rules** (RTM_01), then a **model** (RTM_02) that clears the legit look-alikes the rules flag, such as
  in-app micro-payment bursts and family remittances.
- **Managed Lakebase streaming sink** (`writeStream.format("postgresql")`, `upsertkey`, DBR 19 merge strategies). It
  replaces the hand-written `foreach` writer: no credential handling, and no token TTL.

### Measured (dev workspace, DBR 19.x, 3× i3.xlarge, MSK in the same region over a private network)

| Path | p50 | p90 | p99 / max |
|---|---|---|---|
| RTM Kafka → Kafka (stateless) | 6 ms | 12 ms | 234 ms p99 |
| RTM stateful → managed Lakebase sink (produce → visible in Lakebase) | 87 ms | 117 ms | 138 ms max |
| Same with merge strategy `latestBy(event_ms)` | 100 ms | 104 ms | 108 ms max |
| **Full DIY path**: Python `transformWithState` + rules + model + managed sink, event → committed in Lakebase (20 payments/s, tuned) | **79 ms** | **175 ms** | startup tail |

Tuning that mattered for the full path, measured before → after:
- sink `batchinterval` 100 ms → 10 ms took the commit step from 154 to 16 ms p50;
- Python `transformWithState` input batching 50 → 5 ms took in-stream scoring from 190 to 59 ms p50.

Both are set in `resources/00_config.py`.

Your numbers depend on network distance to the brokers, partitions, operators and cluster size.

## Repository layout

| Path | Purpose |
|---|---|
| `notebooks/RTM_00_Quick_Start.py` | Self-contained RTM demo (rate source, no Kafka). Start here |
| `notebooks/RTM_01_Introduction_fraud_detection.py` | DIY rules: Kafka → state → rules → Kafka decision topics |
| `notebooks/RTM_02_Advanced_fraud_detection_ml.py` | DIY ML: train, register @champion, score in-stream, managed Lakebase sink |
| `notebooks/RTM_03_DIY_scoring_service.py` | Long-running DIY scoring service, started and stopped by the fraud console |
| `notebooks/resources/rtm_fraud_core.py` | Shared core: event schema, `CustomerStateProcessor`, rules, model features |
| `notebooks/resources/00_*.py` | Config (Kafka/Lakebase), reference data, generator, training history |
| `notebooks/pipelines/rtm_fraud_serverless.py` | Serverless Lakeflow pipeline variant (RTM, Kafka sink) |
| `notebooks/fv_addon/` | Optional Feature Views add-on (batch, streaming and on-demand features, scorer) |
| `apps/fraud-console/` | Fraud console Databricks App (AppKit: React + Express) |
| `resources/` | Bundle jobs, pipeline and add-on targets |

## Prerequisites

- A Unity Catalog workspace. Classic compute is required for the DIY core, because RTM in notebooks and jobs runs on
  classic only.
- A Kafka cluster, plus a Unity Catalog **Kafka connection** and **service credential**. The code uses Amazon MSK with
  IAM.
- **Network reachability from classic compute to the brokers**: the same or a peered VPC, or a security-group rule for
  the workspace egress IP on public MSK. Serverless reaches public endpoints through Databricks' serverless egress.
- Permission to create a Lakebase project (the `lakebase_project` variable; created if missing).
- Databricks CLI v0.270+.

Cluster settings for Real-Time Mode, which the bundle job sets for you:

| Setting | Value |
|---|---|
| Runtime | **DBR 19.x** (Kinesis polling, sink merge strategies) |
| Access mode | Dedicated |
| Photon | Off |
| Autoscaling | Off (fixed workers) |
| Spark conf | `spark.databricks.streaming.realTimeMode.enabled true` |
| Size | Task slots ≥ Σ over running queries of (source partitions + shuffle partitions). RTM_01 = 3 × (2 + 4) = 18 → 6 × i3.xlarge |

### Real-Time Mode gotchas (all handled in this repo)

- **Every query holds slots for all its stages, batch queries included.** Do batch Spark work (reference loads,
  history, label writes) before starting RTM queries or after stopping them. If you don't, new queries fail with
  `CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT`. Give demo notebooks that leave a `display()` query running their own cluster.
- **Keep scan stages out of the RTM plan.** A broadcast join against a Delta table adds its scan stage, one task per
  file split, to every query's slot budget. Collect small reference data into a local relation first, and `coalesce(1)` it: `createDataFrame` over many rows is parallelized across all cluster cores, which silently adds a stage that wide (`local_customers`).
- **Keep UDF closures small.** Large captured objects are shipped as broadcast files, which is fragile on long-running
  tasks. Load the model once per Python worker from a UC Volume instead (`load_model_cached`).
- **Use row-at-a-time Python UDFs for scoring.** Pandas UDFs, including `mlflow.pyfunc.spark_udf`, batch through Arrow
  and perform poorly at RTM's per-record batch size.
- **`current_timestamp()` is fixed for the whole long-running batch.** Use a per-row UDF (`wallclock_ts`) for decision
  timestamps, and let Lakebase stamp `commit_ts DEFAULT clock_timestamp()` for true end-to-end latency.
- **Tune for latency at modest rates:** lower the sink `batchinterval` and Python state input batching (see above).
- **Seed state on a new checkpoint** with `transformWithState(initialState=...)`. Otherwise every customer starts cold,
  a state distribution the model never saw in training.

## Deploy and run

```bash
databricks bundle deploy -t dev -p <profile> \
  --var catalog=<catalog> --var schema=<schema> \
  --var kafka_connection=<uc-kafka-connection> --var service_credential=<uc-service-credential>

# DIY core: quick start -> rules (RTM_01) -> ML + Lakebase (RTM_02)
databricks bundle run rtm_fraud_diy -t dev -p <profile> --var ...

# Long-running DIY scoring service (or press Warm up in the fraud console)
databricks bundle run rtm_fraud_diy_service -t dev -p <profile> --var ...

# Serverless variant (continuous pipeline; stop it when done)
databricks bundle run rtm_fraud_serverless -t dev -p <profile> --var ...
```

For your first run, the notebooks can also be opened and run cell by cell on a cluster with the settings above.

### Fraud console (Databricks App)

```bash
# DIY core + console in DIY mode (needs a SQL warehouse for the payment generator's customer lookup)
scripts/deploy_app.sh -t dev_console -p <profile> --var warehouse_id=<id> --var ...
uv run --with "databricks-sdk>=0.70" --with "psycopg[binary]" scripts/grant_app_access.py --profile <profile> \
  --app-name <app> --catalog <catalog> --schema <schema> --kafka-connection <conn> --service-credential <cred> \
  --lakebase-project rtm-fraud --job-id <rtm_fraud_diy_service job id>
```

Run RTM_02 once first (it trains and registers the model the service loads). In the console, **Warm up** starts the DIY
scoring service (RTM_03) and **Turn off** cancels it. `deploy_app.sh` builds the app and deploys it with the resolved
command and environment, because `bundle run` can deploy an app without them.

Measured with live console traffic (20 payments/s): event → committed in Lakebase **p50 54 ms, p90 77 ms, p99 111 ms**.

### Optional: Feature Views add-on

```bash
databricks bundle deploy -t dev_fv -p <profile> --var ...
databricks bundle run fraud_end_to_end -t dev_fv -p <profile> --var ...
```

The `*_fv` targets add the Feature Views jobs (serverless), using the same catalog, schema, Kafka connection and payments
topic as the DIY track. See `notebooks/fv_addon/`.

## Key variables

| Variable | Default | Meaning |
|---|---|---|
| `catalog` / `schema` | `fins_industry_solutions` / `rtm_fraud_<user>` | All Unity Catalog assets |
| `kafka_connection` / `service_credential` | `msk_kafka` | UC Kafka connection and the credential used for MSK IAM |
| `kafka_topic` | `rtm-fraud-payments-<user>` | Payments topic (shared by all tracks) |
| `lakebase_project` | `rtm-fraud` | Lakebase project for the DIY managed sink |
| `spark_version` / `node_type_id` / `num_workers` | `19.x-scala2.13` / `i3.xlarge` / `6` | DIY classic cluster |

## Preview features

- **Lakebase streaming sink** (`format("postgresql")`): Public Preview. RealTime and ProcessingTime triggers run on
  classic compute only, and the sink is not supported inside Lakeflow pipelines. That is why the serverless variant
  writes to Kafka.
- Feature Views streams and SawtoothWindow (add-on only): Preview.

## Cleanup

```bash
bash scripts/cleanup.sh
```

This removes the bundle's jobs and pipeline. Delete the Lakebase project, the Kafka topics and, if you used the add-on,
its endpoints and online store when you no longer need them.

## Cost considerations

- Classic RTM cluster for the DIY jobs (fixed size, on demand). Stop the service job when idle.
- Lakebase Autoscaling project (scales to zero).
- Kafka cluster.
- Optional: the serverless pipeline, the Feature Views add-on (serverless pipelines, endpoints, online store) and the
  Databricks App.

## References

- [Real-Time Mode](https://docs.databricks.com/aws/en/structured-streaming/real-time.html) ·
  [reference](https://docs.databricks.com/aws/en/structured-streaming/real-time/reference) ·
  [in Lakeflow pipelines](https://docs.databricks.com/aws/en/ldp/real-time)
- [transformWithState](https://docs.databricks.com/aws/en/stateful-applications/)
- [Lakebase streaming sink](https://docs.databricks.com/aws/en/structured-streaming/lakebase)
- [Feature Store streams](https://docs.databricks.com/aws/en/machine-learning/feature-store/streams)

## Authors

- **Sixuan He** ([sixuan.he@databricks.com](mailto:sixuan.he@databricks.com))
- **Navneeth Nair** ([navneeth.nair@databricks.com](mailto:navneeth.nair@databricks.com))
- Feature Views add-on and fraud console adapted from work by **Tian Tan** ([tian.tan@databricks.com](mailto:tian.tan@databricks.com))

## Contributing

We welcome contributions. See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

## Security

Please review [SECURITY.md](SECURITY.md).

## License

&copy; 2026 Databricks, Inc. All rights reserved.

The source in this project is provided subject to the [Databricks License](https://databricks.com/db-license-source).
Third-party libraries are subject to the licenses below.

| Package | License | Copyright |
|---------|---------|-----------|
| confluent-kafka | Apache 2.0 | Confluent Inc. |
| aws-msk-iam-sasl-signer-python | Apache 2.0 | Amazon.com, Inc. |
| psycopg | LGPL 3.0 | Daniele Varrazzo |
| pandas | BSD 3-Clause | AQR Capital Management |
| scikit-learn | BSD 3-Clause | The scikit-learn developers |
| databricks-sdk | Apache 2.0 | Databricks, Inc. |

The fraud console's Node dependencies are listed in `apps/fraud-console/package.json`. Run a license check before
publishing.

## Support

1. Check the [Databricks documentation](https://docs.databricks.com)
2. Open an issue in this repository
3. Contact Databricks support if you're a customer
