# Databricks notebook source
# MAGIC %md
# MAGIC # Part 3: DIY real-time scoring service (long-running)
# MAGIC
# MAGIC The production shape of RTM_02 with no demo and no cleanup. It loads the **@champion** model and its
# MAGIC thresholds produced by RTM_02, then runs two Real-Time Mode queries until the job is cancelled:
# MAGIC
# MAGIC - Kafka payments → per-customer state → model → **managed Lakebase sink** `rtm_diy.decisions`
# MAGIC - the same state → `rtm_diy.customer_state` (merge strategy, out-of-order safe)
# MAGIC
# MAGIC The fraud console's **Warm up** starts this job and **Turn off** cancels it. Run RTM_02 once first, to train
# MAGIC and register the model.

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_industry_solutions", "Catalog")
dbutils.widgets.text("schema", "", "Schema (blank = rtm_fraud_<user>)")
dbutils.widgets.text("kafka_connection", "msk_kafka", "UC Kafka connection")
dbutils.widgets.text("service_credential", "msk_kafka", "UC service credential")
dbutils.widgets.text("kafka_topic", "", "Payments topic (blank = per user)")
dbutils.widgets.text("lakebase_project", "rtm-fraud", "Lakebase project")
dbutils.widgets.text("starting_offsets", "latest", "Kafka starting offsets on a new checkpoint")

# COMMAND ----------

# MAGIC %run ./resources/00_config

# COMMAND ----------

# MAGIC %run ./resources/00_reference_data

# COMMAND ----------

# MAGIC %run ./resources/00_customer_state

# COMMAND ----------

import os

import pandas as pd
from mlflow import MlflowClient
from pyspark.sql.functions import udf

spark.conf.set("spark.sql.shuffle.partitions", "4")
KAFKA_MAX_PARTITIONS = 2
ensure_topics([kafka_topic])
ensure_lakebase_project()

MODEL_NAME = f"{catalog}.{schema}.rtm_fraud_diy_model"
MODEL_PATH = f"/Volumes/{catalog}/{schema}/artifacts/rtm_fraud_diy_model.pkl"
HISTORY = f"`{catalog}`.`{schema}`.payment_history"
if not os.path.exists(MODEL_PATH):
    raise RuntimeError(f"{MODEL_PATH} not found: run RTM_02 first to train and register the model.")
_mc = MlflowClient(registry_uri="databricks-uc")
_v = _mc.get_model_version_by_alias(MODEL_NAME, "champion")
T_STEP_UP, T_DECLINE = float(_v.tags["t_step_up"]), float(_v.tags["t_decline"])
MODEL_VERSION = _v.version
print(f"{MODEL_NAME} v{MODEL_VERSION} @champion  thresholds step_up={T_STEP_UP} decline={T_DECLINE}")


@udf(T.DoubleType())
def fraud_probability(amount, payment_type, category, dest, home, count_5m, sum_10m, n, mean, std, is_new_dest):
    m = load_model_cached(MODEL_PATH)
    x = model_features(amount, payment_type, category, dest, home, count_5m, sum_10m, n, mean, std, is_new_dest)
    return float(m.predict_proba(pd.DataFrame([x], columns=MODEL_FEATURES))[0, 1])

# COMMAND ----------

CKPT = f"{checkpoint_root}/rtm03_service"
seed = initial_state_from_history(spark.table(HISTORY)) if spark.catalog.tableExists(HISTORY.replace("`", "")) else None
scored = (score_rules(with_customer_state(
              read_payments(dbutils.widgets.get("starting_offsets"), max_partitions=KAFKA_MAX_PARTITIONS),
              initial_state=seed))
          .withColumn("fraud_probability", F.round(fraud_probability(
              "amount", "payment_type", "merchant_category", "dest_country", "home_country", "txn_count_5m",
              "amount_sum_10m", "amount_n", "amount_mean", "amount_std", "is_new_dest"), 4))
          .withColumn("decision", F.when(F.col("fraud_probability") >= T_DECLINE, "DECLINE")
                      .when(F.col("fraud_probability") >= T_STEP_UP, "STEP_UP").otherwise("APPROVE"))
          .withColumn("decision_ts", wallclock_ts()))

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


ensure_decisions_table(f"{lakebase_pg_schema}.decisions")
to_lakebase(decisions_out, f"{lakebase_pg_schema}.decisions", "txn_id", "svc_decisions")
to_lakebase(state_out, f"{lakebase_pg_schema}.customer_state", "customer_id", "svc_customer_state",
            {"upsert.mergeStrategies": "last_event_ms:greatest", "upsert.defaultMergeStrategy": "latestBy(last_event_ms)"})
print("DIY scoring service running; cancel the job run to stop.")
spark.streams.awaitAnyTermination()
