# Databricks notebook source
# MAGIC %md
# MAGIC # Per-customer state + rule signals (`%run ./resources/00_customer_state`, after `00_reference_data`)
# MAGIC
# MAGIC The **DIY** heart of the accelerator. `CustomerStateProcessor` (in `resources/rtm_fraud_core.py`) is a
# MAGIC `transformWithState` processor keyed by `customer_id`, updated per event in Real-Time Mode:
# MAGIC
# MAGIC | State | Type | TTL | Feature(s) emitted | Feature Views track counterpart |
# MAGIC |---|---|---|---|---|
# MAGIC | recent payments `(event_ms, amount)` | ListState | 10 min | `txn_count_5m`, `amount_sum_10m` | Rolling 5m count, 10m sum |
# MAGIC | amount profile (Welford n, mean, M2) | ValueState | 30 days | `amount_mean`, `amount_std`, `amount_n` | Sawtooth 30d avg / stddev / count |
# MAGIC | destination countries seen | MapState | 90 days | `is_new_dest` (exact, per event) | distinct dest countries 30d (daily batch) |
# MAGIC
# MAGIC **Score before update:** features describe the customer *before* the current payment. That matches the
# MAGIC Feature Views path, where the app scores a payment before producing it.

# COMMAND ----------

from pyspark.sql.functions import udf


def with_customer_state(payments_df, initial_state=None):
    """payments (from read_payments) -> payments + per-customer state features.

    initial_state: optional GroupedData from initial_state_from_history(...) to seed state on a NEW checkpoint
    (DIY backfill). Without it, every customer starts with empty state: a cold start the model never saw in training.
    """
    kwargs = {"initialState": initial_state} if initial_state is not None else {}
    return (payments_df.groupBy("customer_id")
            .transformWithState(statefulProcessor=CustomerStateProcessor(), outputStructType=STATE_OUTPUT_SCHEMA,
                                outputMode="Update", timeMode="processingTime", **kwargs))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enrichment (broadcast join) and rule signals
# MAGIC Customer attributes are joined with a **broadcast stream-static join** (the only join type Real-Time Mode
# MAGIC supports). That keeps UDF closures tiny: large closures are shipped as broadcast files, which is fragile on
# MAGIC long-running RTM tasks.
# MAGIC
# MAGIC Rules add points (capped at 100): **≥ 70 → DECLINE, ≥ 40 → STEP_UP, else APPROVE**. They are explainable but
# MAGIC blunt. Legit look-alikes, such as a large family remittance to a high-risk country, get flagged, and 02_ml_lakebase's
# MAGIC model fixes that.

# COMMAND ----------

_customers_ref = local_customers(spark, CUSTOMERS)  # local relation: no scan stage in the RTM slot budget


@udf(T.StructType([T.StructField("rule_score", T.IntegerType()), T.StructField("reasons", T.ArrayType(T.StringType())),
                   T.StructField("amount_z", T.DoubleType())]))
def rule_score(amount, payment_type, category, dest, home, count_5m, n, mean, std, is_new_dest):
    return rule_points(amount, payment_type, category, dest, home, count_5m, n, mean, std, is_new_dest)


def decision_col(score_col):
    return F.when(score_col >= DECLINE_AT, "DECLINE").when(score_col >= STEP_UP_AT, "STEP_UP").otherwise("APPROVE")


def score_rules(state_df):
    """state features -> enrichment + rule score, reasons and decision, plus a decision timestamp."""
    return (state_df
            .transform(lambda df: enrich_with_customers(df, _customers_ref))
            .withColumn("_r", rule_score("amount", "payment_type", "merchant_category", "dest_country", "home_country",
                                         "txn_count_5m", "amount_n", "amount_mean", "amount_std", "is_new_dest"))
            .withColumn("rule_score", F.col("_r.rule_score")).withColumn("reasons", F.col("_r.reasons"))
            .withColumn("amount_z", F.col("_r.amount_z")).drop("_r")
            .withColumn("decision", decision_col(F.col("rule_score")))
            .withColumn("decision_ts", wallclock_ts()))  # per row; current_timestamp() is per RTM batch

print("customer state + rules ready (customers joined by broadcast)")
