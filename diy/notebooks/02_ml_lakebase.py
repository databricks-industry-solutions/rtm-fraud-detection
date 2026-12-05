# Databricks notebook source
# MAGIC %md
# MAGIC # Part 2: ML Fraud Scoring in Real-Time Mode + Lakebase (managed sink, DIY)
# MAGIC
# MAGIC Upgrades Part 1 from hand-tuned points to a **model**. It scores inside the stream and lands decisions and
# MAGIC per-customer state in **Lakebase** (managed Postgres) with the **managed streaming sink**, ready for apps.
# MAGIC
# MAGIC | Concept | What it is | Used for |
# MAGIC |---|---|---|
# MAGIC | `transformWithState` | Per-key state with TTL | Velocity, spend, amount profile, destination history |
# MAGIC | Model in a Python UDF | Fitted sklearn model broadcast to executors | Per-event scoring at RTM latency (no pandas/Arrow batching) |
# MAGIC | Managed Lakebase sink | `writeStream.format("postgresql")` with `upsertkey` (Public Preview) | Upsert decisions and state; credentials and retries handled for you |
# MAGIC | Merge strategies (DBR 19) | `upsert.mergeStrategies` | Out-of-order safe state rows (`latestBy(last_event_ms)`) |
# MAGIC
# MAGIC Replaces the earlier hand-written `foreach` writer. The managed sink handles connections, OAuth refresh,
# MAGIC batching, upserts and retries.
# MAGIC
# MAGIC **Prerequisites:** same cluster as Part 1 (DBR 19.x, Dedicated, Photon off, RTM conf), and permission to create a
# MAGIC Lakebase project (or an existing one in the `lakebase_project` widget).

# COMMAND ----------

# MAGIC %md ## 1 · Setup

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_industry_solutions", "Catalog")
dbutils.widgets.text("schema", "", "Schema (blank = rtm_fraud_<user>)")
dbutils.widgets.text("kafka_connection", "msk_kafka", "UC Kafka connection")
dbutils.widgets.text("service_credential", "msk_kafka", "UC service credential")
dbutils.widgets.text("kafka_topic", "", "Payments topic (blank = per user)")
dbutils.widgets.text("lakebase_project", "rtm-fraud", "Lakebase project")

# COMMAND ----------

# MAGIC %run ./resources/00_config

# COMMAND ----------

# MAGIC %run ./resources/00_reference_data

# COMMAND ----------

# MAGIC %run ./resources/00_customer_state

# COMMAND ----------

spark.conf.set("spark.sql.shuffle.partitions", "4")
KAFKA_MAX_PARTITIONS = 2
ensure_topics([kafka_topic])
ensure_lakebase_project()
CKPT = f"{checkpoint_root}/rtm02"
DECISIONS_TABLE = f"{lakebase_pg_schema}.decisions"
STATE_TABLE = f"{lakebase_pg_schema}.customer_state"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Labeled history and training features
# MAGIC The DIY cost: the streaming features come from `transformWithState`, so training needs a **batch replica** of
# MAGIC the same logic (prior events only, cumulative amount profile, first-ever destination). `model_features()` is
# MAGIC shared by training and the streaming UDF, so the vector is built one way.

# COMMAND ----------

# MAGIC %run ./resources/00_training_data

# COMMAND ----------

hist_pdf = history_with_state_features().toPandas().sort_values("event_ms")
X = pd.DataFrame([model_features(r.amount, r.payment_type, r.merchant_category, r.dest_country, r.home_country,
                                 r.txn_count_5m, r.amount_sum_10m, r.amount_n, r.amount_mean, r.amount_std,
                                 r.is_new_dest) for r in hist_pdf.itertuples()], columns=MODEL_FEATURES)
y = hist_pdf["is_fraud"].astype(int).values
cut = int(len(X) * 0.8)  # out-of-time split: train on the first 80% of time, test on the last 20%
X_tr, X_te, y_tr, y_te = X.iloc[:cut], X.iloc[cut:], y[:cut], y[cut:]
amt_te = hist_pdf["amount"].values[cut:]
print(f"train {len(X_tr):,} ({y_tr.mean():.2%} fraud) | test {len(X_te):,} ({y_te.mean():.2%} fraud)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Train, choose thresholds on dollar loss, register in Unity Catalog
# MAGIC Thresholds use the same placeholder cost model as the Feature Views track:
# MAGIC - a missed fraud costs its amount;
# MAGIC - a false decline costs 4;
# MAGIC - a step-up costs 0.5 in friction and catches 70% of the fraud it challenges.

# COMMAND ----------

import mlflow
from mlflow.models import infer_signature
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, roc_auc_score

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment(f"/Users/{username}/rtm_fraud_diy")
MODEL_NAME = f"{catalog}.{schema}.rtm_fraud_diy_model"
FP_COST, STEP_UP_FRICTION, STEP_UP_CATCH = 4.0, 0.5, 0.7


# >>> how:diy_train
def expected_loss(p, y_true, amt, t_step, t_dec):
    dec, step = p >= t_dec, (p >= t_step) & (p < t_dec)
    return float(np.sum(np.where(y_true == 1,
                                 np.where(dec, 0, np.where(step, amt * (1 - STEP_UP_CATCH) + STEP_UP_FRICTION, amt)),
                                 np.where(dec, FP_COST, np.where(step, STEP_UP_FRICTION, 0)))))


with mlflow.start_run(run_name="rtm_fraud_diy_hgb") as run:
    model = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.08, max_leaf_nodes=31,
                                           class_weight="balanced", random_state=42).fit(X_tr, y_tr)
    p_te = model.predict_proba(X_te)[:, 1]
    grid = [(s, d) for s in np.arange(0.05, 0.95, 0.05) for d in np.arange(0.10, 1.0, 0.05) if d > s]
    T_STEP_UP, T_DECLINE = min(grid, key=lambda sd: expected_loss(p_te, y_te, amt_te, *sd))
    metrics = {"auc_roc": roc_auc_score(y_te, p_te), "pr_auc": average_precision_score(y_te, p_te),
               "t_step_up": float(T_STEP_UP), "t_decline": float(T_DECLINE),
               "loss_model": expected_loss(p_te, y_te, amt_te, T_STEP_UP, T_DECLINE),
               "loss_approve_all": float(np.sum(amt_te[y_te == 1]))}
    mlflow.log_metrics(metrics)
    mlflow.sklearn.log_model(model, name="model", registered_model_name=MODEL_NAME,
                             signature=infer_signature(X_tr.head(200), model.predict_proba(X_tr.head(200))[:, 1]),
                             input_example=X_tr.head(3))
# <<< how:diy_train
from mlflow import MlflowClient
_mc = MlflowClient()
MODEL_VERSION = max(int(v.version) for v in _mc.search_model_versions(f"name='{MODEL_NAME}'"))
_mc.set_registered_model_alias(MODEL_NAME, "champion", MODEL_VERSION)
for k, v in {"t_step_up": T_STEP_UP, "t_decline": T_DECLINE}.items():
    _mc.set_model_version_tag(MODEL_NAME, str(MODEL_VERSION), k, f"{v:.2f}")
print({k: round(v, 4) for k, v in metrics.items()}, f"-> {MODEL_NAME} v{MODEL_VERSION} @champion")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Payment generator (batch setup before any RTM query starts)
# MAGIC On a Real-Time Mode cluster every query, **batch included**, needs task slots for all its stages at once, so all
# MAGIC batch Spark work happens before the RTM queries start, and the labels analysis happens after they stop.

# COMMAND ----------

# MAGIC %run ./resources/00_datagenerator

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Streaming: state → model → decisions
# MAGIC The fitted model is **captured in the UDF closure** (shipped to executors) and scored in a plain Python UDF, one row at a time. Pandas UDFs (including
# MAGIC `mlflow.pyfunc.spark_udf`) batch through Arrow and perform poorly at Real-Time Mode's per-record batch size.

# COMMAND ----------

import pickle
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.artifacts")
MODEL_PATH = f"/Volumes/{catalog}/{schema}/artifacts/rtm_fraud_diy_model.pkl"
with open(MODEL_PATH, "wb") as f:
    pickle.dump(model, f)


@udf(T.DoubleType())
def fraud_probability(amount, payment_type, category, dest, home, count_5m, sum_10m, n, mean, std, is_new_dest):
    # Loaded once per Python worker from the Volume (small closure; nothing large shipped with the task).
    m = load_model_cached(MODEL_PATH)
    x = model_features(amount, payment_type, category, dest, home, count_5m, sum_10m, n, mean, std, is_new_dest)
    return float(m.predict_proba(pd.DataFrame([x], columns=MODEL_FEATURES))[0, 1])


for q in spark.streams.active:
    q.stop()
dbutils.fs.rm(CKPT, True)

# DIY backfill: seed each customer's amount profile and destination history from payment_history (applied on a new
# checkpoint). Without it every customer starts cold, a state distribution the model never saw in training.
seed = initial_state_from_history(spark.table(HISTORY))
scored = (score_rules(with_customer_state(read_payments(max_partitions=KAFKA_MAX_PARTITIONS), initial_state=seed))
          .withColumn("fraud_probability", F.round(fraud_probability(
              "amount", "payment_type", "merchant_category", "dest_country", "home_country", "txn_count_5m",
              "amount_sum_10m", "amount_n", "amount_mean", "amount_std", "is_new_dest"), 4))
          .withColumn("decision", F.when(F.col("fraud_probability") >= T_DECLINE, "DECLINE")
                      .when(F.col("fraud_probability") >= T_STEP_UP, "STEP_UP").otherwise("APPROVE"))
          .withColumn("decision_ts", wallclock_ts()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Land decisions and state in Lakebase with the managed sink
# MAGIC - `rtm_diy.decisions`: one row per payment (`upsertkey txn_id`), read by the fraud console.
# MAGIC - `rtm_diy.customer_state`: one row per customer (`upsertkey customer_id`). It uses a **merge strategy**, so a
# MAGIC   late, older event can never overwrite newer state.
# MAGIC
# MAGIC The sink creates both tables (with primary keys) on first write. It authenticates as the identity running the
# MAGIC query, so there are no credentials in code and no token-TTL caveat.

# COMMAND ----------

decisions_out = scored.select(
    "txn_id", "customer_id", "amount", "payment_type", "merchant_category", "origin_country", "dest_country",
    "txn_count_5m", "amount_sum_10m", F.round("amount_z", 2).alias("amount_z"), "is_new_dest", "rule_score",
    F.array_join("reasons", "; ").alias("reasons"), "fraud_probability", "decision",
    F.lit(f"{MODEL_NAME}/{MODEL_VERSION}").alias("model_version"),
    "event_ts", "kafka_ts", "decision_ts",
    (F.unix_millis("decision_ts") - F.unix_millis("kafka_ts")).alias("processing_latency_ms"))

state_out = scored.select(
    "customer_id", "txn_count_5m", "amount_sum_10m", "amount_n", "amount_mean", "amount_std",
    F.unix_millis("event_ts").alias("last_event_ms"), F.col("decision").alias("last_decision"),
    F.col("fraud_probability").alias("last_fraud_probability"), F.col("decision_ts").alias("updated_ts"))


def to_lakebase(df, table, key, name, extra=None):
    return (df.writeStream.format("postgresql").outputMode("update")
            .option("endpoint", lakebase_sink_endpoint).option("database", lakebase_database)
            .option("dbtable", table).option("upsertkey", key).options(**LAKEBASE_SINK_LOW_LATENCY)
            .options(**(extra or {}))
            .option("checkpointLocation", f"{CKPT}/{name}").queryName(name)
            .trigger(realTime="5 minutes").start())


ensure_decisions_table(DECISIONS_TABLE)  # adds commit_ts DEFAULT clock_timestamp()
decisions_q = to_lakebase(decisions_out, DECISIONS_TABLE, "txn_id", "lakebase_decisions")
state_q = to_lakebase(state_out, STATE_TABLE, "customer_id", "lakebase_customer_state",
                      {"upsert.mergeStrategies": "last_event_ms:greatest",
                       "upsert.defaultMergeStrategy": "latestBy(last_event_ms)"})
print(f"writing {DECISIONS_TABLE} and {STATE_TABLE} -> {lakebase_sink_endpoint}")

# COMMAND ----------

# MAGIC %md ## 7 · Demo

# COMMAND ----------

time.sleep(45)  # let both RTM queries schedule their long-running tasks before traffic starts
run_baseline_generator(duration_seconds=60, tps=20)
for p in ["card_testing", "account_takeover", "amount_spike", "legit_burst"]:
    inject_fraud_pattern(p)
    time.sleep(5)
time.sleep(10)
for q in (decisions_q, state_q):
    lat = rtm_latency(q.lastProgress)
    print(q.name, {k: {p: v.get(p) for p in ("P50", "P90", "P99")} for k, v in lat.items()} or
          f"(no RTM latency block; progress keys: {sorted((q.lastProgress or {}).keys())})")

# COMMAND ----------

# DBTITLE 1,7.1 Decisions in Lakebase (what the app reads; a Postgres query, no Spark)
with lakebase_connect() as c:
    rows = c.execute(f"""
      SELECT decision, count(*), round(avg(fraud_probability)::numeric, 3),
             percentile_cont(0.5) WITHIN GROUP (ORDER BY processing_latency_ms) AS proc_p50,
             percentile_cont(0.99) WITHIN GROUP (ORDER BY processing_latency_ms) AS proc_p99,
             percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM commit_ts - event_ts) * 1000) AS e2e_p50,
             percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM commit_ts - event_ts) * 1000) AS e2e_p99
      FROM {DECISIONS_TABLE} WHERE event_ts > now() - interval '10 minutes' AND commit_ts >= event_ts
      GROUP BY decision ORDER BY decision""").fetchall()
# proc = Kafka append -> scored (in-stream); e2e = event_time -> row committed in Lakebase (the app-visible latency)
display(pd.DataFrame(rows, columns=["decision", "n", "avg_p", "proc_p50_ms", "proc_p99_ms", "e2e_p50_ms", "e2e_p99_ms"]))

# COMMAND ----------

# MAGIC %md ## 8 · Stop, then compare model vs rules on the injected patterns

# COMMAND ----------

for q in spark.streams.active:
    q.stop()
flush_labels()

with lakebase_connect() as c:
    d = pd.DataFrame(c.execute(f"SELECT txn_id, rule_score, fraud_probability, decision FROM {DECISIONS_TABLE}")
                     .fetchall(), columns=["txn_id", "rule_score", "fraud_probability", "decision"])
lab = spark.table(LABELS).toPandas()
m = d.merge(lab, on="txn_id", how="left").fillna({"pattern": "normal", "is_fraud": 0})
m["rule_decision"] = np.where(m.rule_score >= DECLINE_AT, "DECLINE", np.where(m.rule_score >= STEP_UP_AT, "STEP_UP", "APPROVE"))
display(m.groupby("pattern").agg(n=("txn_id", "count"),
                                 model_flagged=("decision", lambda s: (s != "APPROVE").mean()),
                                 rules_flagged=("rule_decision", lambda s: (s != "APPROVE").mean())).reset_index())

# COMMAND ----------

# MAGIC %md ## 9 · Cleanup (queries and checkpoints; Lakebase tables are kept for the app and 03_scoring_service)

# COMMAND ----------

for q in spark.streams.active:
    q.stop()
dbutils.fs.rm(CKPT, True)
