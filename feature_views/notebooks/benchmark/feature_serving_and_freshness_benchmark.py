# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Scoring latency and feature freshness benchmark
# MAGIC Two numbers decide whether real-time fraud scoring works, both measured live here:
# MAGIC
# MAGIC 1. **Scoring latency**: payment request -> `fraud_probability` + `decision` from the route-optimized
# MAGIC    scorer, including the online feature lookups and the on-demand functions. Optionally the
# MAGIC    Feature Serving endpoint too.
# MAGIC 2. **Feature freshness** (`run_freshness=true`, Part 2): Kafka write -> ingestion -> Real-Time Mode
# MAGIC    aggregation -> online store, measured **per event**. Each marker is one payment for a fresh
# MAGIC    `customer_id`, read back from the `customer_txn_count_5m` online table as `commit_time - event_time`.
# MAGIC
# MAGIC Results land in `results_table` for the dashboard: Part 1 -> `part1_latency_results`, Part 2 ->
# MAGIC `part2_latency_results`. Latency is measured from this driver with one persistent HTTP session.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0" "databricks-sdk>=0.138.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys, time, statistics, uuid
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc
import ro_query

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("scorer_endpoint", "fraud-scorer-online")
dbutils.widgets.text("feature_endpoint", "")            # optional: also time Feature Serving
dbutils.widgets.text("query_sp_scope", "")   # secret scope with sp_client_id, sp_client_secret (bundle var query_sp_scope)
dbutils.widgets.text("results_table", "part1_latency_results")
dbutils.widgets.text("n_requests", "200")
dbutils.widgets.dropdown("run_freshness", "false", ["false", "true"])
dbutils.widgets.text("kafka_connection", "msk_kafka")
dbutils.widgets.text("service_credential", "msk_kafka")
dbutils.widgets.text("topic", "fins-payment-events")
dbutils.widgets.text("n_markers", "200")
dbutils.widgets.text("spacing_sec", "2")
dbutils.widgets.text("warmup_discard", "5")
dbutils.widgets.text("settle_timeout_sec", "600")

SCORER = dbutils.widgets.get("scorer_endpoint").strip()
FEATURES_EP = dbutils.widgets.get("feature_endpoint").strip()
SCOPE = dbutils.widgets.get("query_sp_scope").strip()
RESULTS = dbutils.widgets.get("results_table").strip()
N = int(dbutils.widgets.get("n_requests"))
RUN_FRESHNESS = dbutils.widgets.get("run_freshness") == "true"
N_MARKERS = int(dbutils.widgets.get("n_markers"))
SPACING_SEC = float(dbutils.widgets.get("spacing_sec"))
WARMUP_DISCARD = int(dbutils.widgets.get("warmup_discard"))
SETTLE_TIMEOUT_SEC = int(dbutils.widgets.get("settle_timeout_sec"))

import pandas as pd
from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient
from databricks.feature_engineering import FeatureEngineeringClient
w = WorkspaceClient()
fe = FeatureEngineeringClient()
try:
    CID, CSEC = dbutils.secrets.get(SCOPE, "sp_client_id"), dbutils.secrets.get(SCOPE, "sp_client_secret")
except Exception as e:  # scope not configured: route-optimized endpoints need a query service principal
    dbutils.notebook.exit(f"SKIPPED: no query service principal (secret scope {SCOPE!r} with sp_client_id / "
                          f"sp_client_secret not readable: {type(e).__name__}). Create one to benchmark serving.")


def pct(xs, p):
    """Nearest-rank percentile."""
    if not xs:
        return None
    s = sorted(xs)
    return round(s[min(len(s) - 1, max(0, (p * len(s) + 99) // 100 - 1))], 1)

# COMMAND ----------
# MAGIC %md ## 1 · Scoring latency
# MAGIC Route-optimized endpoints need an OAuth token downscoped to the endpoint, minted by a service
# MAGIC principal with `CAN_QUERY` (the notebook identity cannot mint one). Token minting is excluded.

# COMMAND ----------
pool = (spark.sql(f"""SELECT l.customer_id, l.amount, l.payment_type, l.origin_country, l.dest_country
                      FROM `{catalog}`.`{schema}`.{fc.LABELS} l ORDER BY l.event_time DESC LIMIT 500""")
        .toPandas().to_dict("records"))
records = [{**r, "amount": float(r["amount"])} for r in pool]

rows = []


def measure(client, make_payload, label):
    client.warm(make_payload(0))
    for i in range(10):
        client.query(make_payload(i))
    lat = [client.query(make_payload(i))[1] for i in range(N)]
    stats = {"stage": label, "p50": pct(lat, 50), "p95": pct(lat, 95), "p99": pct(lat, 99),
             "mean": round(statistics.mean(lat), 1)}
    print(f"MEASURED {label}: n={N} p50={stats['p50']}ms p95={stats['p95']}ms p99={stats['p99']}ms mean={stats['mean']}ms")
    rows.append(stats)


scorer = ro_query.RouteOptimizedClient(SCORER, CID, CSEC, w)
measure(scorer, lambda i: [records[i % len(records)]], "score_one_payment")
if FEATURES_EP:
    features = ro_query.RouteOptimizedClient(FEATURES_EP, CID, CSEC, w)
    measure(features, lambda i: [{"customer_id": records[i % len(records)]["customer_id"]}], "feature_lookup")

# COMMAND ----------
# MAGIC %md ## 2 · Feature freshness: one payment -> online store
# MAGIC One Kafka record per marker, each for its own fresh `customer_id`, so every measurement is a clean
# MAGIC single-event path. Needs the Part 2 ingestion and RTM pipelines RUNNING.

# COMMAND ----------
probe = None
if RUN_FRESHNESS:
    bootstrap = dict(w.connections.get(name=dbutils.widgets.get("kafka_connection").strip()).options or {})["bootstrap_servers"]
    opts = {"kafka.bootstrap.servers": bootstrap,
            "databricks.serviceCredential": dbutils.widgets.get("service_credential").strip()}
    topic = dbutils.widgets.get("topic").strip()

    online_tbl = next((m.table_name for m in fe.list_materialized_features(
        feature_name=f"{catalog}.{schema}.customer_txn_count_5m") if m.is_online), None)
    if not online_tbl:
        raise RuntimeError("customer_txn_count_5m is not materialized online; run notebook 08 first")

    def emit(customer_id):
        spark.range(1).select(
            F.lit(customer_id).alias("key"),
            F.to_json(F.struct(
                F.lit(f"mk_{customer_id}").alias("txn_id"), F.lit(customer_id).alias("customer_id"),
                F.lit("acct_marker").alias("account_id"),
                F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("event_time"),
                F.lit(1.0).alias("amount"), F.lit("card_present").alias("payment_type"),
                F.lit("marker").alias("merchant_category"), F.lit("US").alias("origin_country"),
                F.lit("US").alias("dest_country"))).alias("value"),
        ).write.format("kafka").options(**opts).option("topic", topic).save()

    run_tag = f"fresh{uuid.uuid4().hex[:6]}"
    ids = []
    for i in range(N_MARKERS):
        cid = f"{run_tag}_{i}"
        emit(cid)
        ids.append(cid)
        time.sleep(SPACING_SEC)
    idlist = "','".join(ids)
    deadline = time.time() + SETTLE_TIMEOUT_SEC
    while time.time() < deadline:
        landed = spark.sql(f"SELECT count(DISTINCT customer_id) FROM {online_tbl} WHERE customer_id IN ('{idlist}')").first()[0]
        if landed >= len(ids):
            break
        time.sleep(10)
    print(f"landed {landed}/{len(ids)} markers")
    probe = spark.sql(f"""
        WITH per_key AS (
          SELECT customer_id, CAST(split(customer_id, '_')[1] AS INT) AS emit_index,
                 MIN(unix_millis(to_timestamp(commit_time)) - unix_millis(to_timestamp(event_time))) AS lag_ms
          FROM {online_tbl}
          WHERE customer_id IN ('{idlist}') AND event_time IS NOT NULL AND is_timer = false
          GROUP BY customer_id)
        SELECT count(*) AS n, percentile_approx(lag_ms, 0.50) AS p50, percentile_approx(lag_ms, 0.95) AS p95,
               percentile_approx(lag_ms, 0.99) AS p99, avg(lag_ms) AS mean,
               sum(CASE WHEN lag_ms < 1000 THEN 1 ELSE 0 END) AS under_1s
        FROM per_key WHERE emit_index >= {WARMUP_DISCARD}""").first().asDict()
    if probe["n"]:
        print(f"MEASURED freshness: n={probe['n']} p50={probe['p50']}ms p95={probe['p95']}ms "
              f"p99={probe['p99']}ms, under 1 s: {probe['under_1s']}/{probe['n']}")
        rows.append({"stage": "freshness_event_to_online", "p50": float(probe["p50"]), "p95": float(probe["p95"]),
                     "p99": float(probe["p99"]), "mean": round(float(probe["mean"]), 1)})
    else:
        print("No markers landed: check that the ingestion and RTM pipelines are RUNNING.")
else:
    print("Freshness disabled (run_freshness=false).")

# COMMAND ----------
# MAGIC %md ## Persist for the dashboard

# COMMAND ----------
out = spark.createDataFrame(pd.DataFrame(rows)).select(
    "stage", *[F.col(c).cast("double").alias(c) for c in ["p50", "p95", "p99", "mean"]],
    F.current_timestamp().alias("measured_at"))
out.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"`{catalog}`.`{schema}`.{RESULTS}")
for t in ["part1_latency_results", "part2_latency_results"]:
    # Keep both tables resolvable for the dashboard even before Part 2 runs.
    spark.sql(f"""CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.{t}
                  (stage STRING, p50 DOUBLE, p95 DOUBLE, p99 DOUBLE, mean DOUBLE, measured_at TIMESTAMP)""")
display(spark.table(f"`{catalog}`.`{schema}`.{RESULTS}"))
