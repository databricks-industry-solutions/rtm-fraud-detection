# Databricks notebook source
# MAGIC %md
# MAGIC # Part 1: Real-Time Payment Fraud Detection (rules, DIY)
# MAGIC
# MAGIC Score every payment **before it settles** with Spark **Real-Time Mode** (RTM): sub-300 ms end to end, same
# MAGIC Structured Streaming APIs, no separate streaming engine.
# MAGIC
# MAGIC This is the **DIY** track: you own the stateful logic (`transformWithState`), the scoring, and the sinks.
# MAGIC The **Feature Views track** (`feature_views/`) solves the same problem with managed features and Model
# MAGIC Serving, so you can compare both.
# MAGIC
# MAGIC ### What this notebook shows
# MAGIC - Payments read from Kafka (UC connection plus service credential, no secrets in code)
# MAGIC - **Per-customer state** with `transformWithState`: 5-minute velocity, 10-minute spend, 30-day amount profile, and
# MAGIC   destination countries seen (TTL-managed)
# MAGIC - **Explainable rules** produce APPROVE / STEP_UP / DECLINE with reasons
# MAGIC - Decisions **routed to Kafka topics** in real time, with RTM latency metrics
# MAGIC
# MAGIC ### Prerequisites
# MAGIC - Classic cluster: **DBR 19.x**, access mode **Dedicated**, **Photon off**, autoscaling off, on-demand instances,
# MAGIC   Spark conf `spark.databricks.streaming.realTimeMode.enabled true`
# MAGIC - A Unity Catalog **Kafka connection** and **service credential**. The included code uses Amazon MSK with IAM
# MAGIC - Network reachability from the cluster to the Kafka brokers (same or peered VPC, or allowed egress)
# MAGIC
# MAGIC | # | Section |
# MAGIC |---|---|
# MAGIC | 1 | Configuration and topics |
# MAGIC | 2 | Reference data |
# MAGIC | 3 | Per-customer state and rules |
# MAGIC | 4 | Payment generator (batch setup before streaming) |
# MAGIC | 5 | Streaming pipeline: read → state → rules → route |
# MAGIC | 6 | Demo: baseline traffic, fraud patterns, a legit look-alike |
# MAGIC | 7 | Stop, then analyze decisions by pattern |
# MAGIC | 8 | Cleanup |

# COMMAND ----------

# MAGIC %md ## 1 · Configuration and topics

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

spark.conf.set("spark.sql.shuffle.partitions", "4")
KAFKA_MAX_PARTITIONS = 2  # RTM slots per query = source partitions + shuffle partitions
ensure_topics([kafka_topic, *decision_topics.values()])
CKPT = f"{checkpoint_root}/rtm01"

# COMMAND ----------

# MAGIC %md ## 2 · Reference data
# MAGIC `customers` (home country, segment, tenure) enriches every payment. It has the same DDL as the Feature Views track's.

# COMMAND ----------

# MAGIC %run ./resources/00_reference_data

# COMMAND ----------

display(spark.table(CUSTOMERS).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Per-customer state and rules
# MAGIC `CustomerStateProcessor` (in `resources/00_customer_state`) keeps, per `customer_id`:
# MAGIC
# MAGIC | State | TTL | Signal |
# MAGIC |---|---|---|
# MAGIC | recent payments | 10 min | velocity (count in 5 min), spend (sum in 10 min) |
# MAGIC | amount profile (running mean and std) | 30 days | amount anomaly (z-score) |
# MAGIC | destination countries seen | 90 days | first payment ever to a country |
# MAGIC
# MAGIC Features are emitted **before** the payment is folded into state (score before update). Rules add points:
# MAGIC **≥ 70 DECLINE, ≥ 40 STEP_UP, else APPROVE**.

# COMMAND ----------

# MAGIC %run ./resources/00_customer_state

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Payment generator (set up before any RTM query starts)
# MAGIC On a Real-Time Mode cluster every query, **batch included**, needs task slots for all its stages at once. Do all
# MAGIC batch Spark work (here: loading the generator's customer pool) **before** starting RTM queries, and analyze
# MAGIC after stopping them. Producing to Kafka during the demo uses no Spark.

# COMMAND ----------

# MAGIC %run ./resources/00_datagenerator

# COMMAND ----------

# MAGIC %md ## 5 · Streaming pipeline

# COMMAND ----------

for q in spark.streams.active:
    q.stop()
dbutils.fs.rm(CKPT, True)

scored = score_rules(with_customer_state(read_payments(max_partitions=KAFKA_MAX_PARTITIONS)))

decisions = scored.select(
    "txn_id", "customer_id", "amount", "payment_type", "merchant_category", "origin_country", "dest_country",
    "home_country", "segment", "txn_count_5m", "amount_sum_10m", "amount_z", "is_new_dest",
    "rule_score", "reasons", "decision", "event_ts", "kafka_ts", "decision_ts",
    (F.unix_millis("decision_ts") - F.unix_millis("kafka_ts")).alias("processing_latency_ms"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 Route decisions to Kafka
# MAGIC One RTM query per decision topic gives independent checkpoints and fault isolation. `realTime="30 seconds"` is
# MAGIC the **checkpoint interval**, not a delay: records are processed continuously.

# COMMAND ----------

def route(decision: str):
    return (decisions.where(F.col("decision") == decision)
            .select(F.col("customer_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
            .writeStream.format("kafka").options(**KAFKA_OPTS).option("topic", decision_topics[decision])
            .option("checkpointLocation", f"{CKPT}/{decision.lower()}")
            .queryName(f"route_{decision.lower()}").outputMode("update")
            .trigger(realTime="30 seconds").start())

route_queries = {d: route(d) for d in DECISIONS}
print("routing:", {d: decision_topics[d] for d in DECISIONS})
print(f"RTM slots held: {len(route_queries)} queries × ({KAFKA_MAX_PARTITIONS} source + 4 shuffle) = "
      f"{len(route_queries) * (KAFKA_MAX_PARTITIONS + 4)}")


_shown_keys = False


def show_rtm_metrics(q) -> None:
    global _shown_keys
    p = q.lastProgress or {}
    lat = rtm_latency(p)
    e2e, proc = lat.get("e2eLatencyMs", {}), lat.get("processingLatencyMs", {})
    pick = lambda d, k: d.get(k, d.get(k.lower()))
    print(f"{q.name:16s} rows={p.get('numInputRows')}  processing p50/p99={pick(proc, 'P50')}/{pick(proc, 'P99')} ms  "
          f"e2e p50/p99={pick(e2e, 'P50')}/{pick(e2e, 'P99')} ms")
    if not lat and not _shown_keys:
        _shown_keys = True
        print("  (no RTM latency block found; progress keys:", sorted(p.keys()), ")")


time.sleep(45)  # let every RTM query schedule its long-running tasks before traffic starts

# COMMAND ----------

# MAGIC %md ## 6 · Demo

# COMMAND ----------

# DBTITLE 1,6.1 Baseline traffic
run_baseline_generator(duration_seconds=60, tps=20)
for q in route_queries.values():
    show_rtm_metrics(q)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2 Card testing
# MAGIC 5 to 20 tiny ecommerce payments within seconds. Velocity and micro-payment points build up: STEP_UP after the
# MAGIC third payment, DECLINE after the tenth.

# COMMAND ----------

inject_fraud_pattern("card_testing")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.3 Account takeover
# MAGIC Large wires to a high-risk country the customer has never paid: amount anomaly, first-time destination and a
# MAGIC high-risk country together give a DECLINE.

# COMMAND ----------

inject_fraud_pattern("account_takeover")

# COMMAND ----------

# MAGIC %md ### 6.4 Amount spike (8x to 30x the customer's usual amount) → STEP_UP

# COMMAND ----------

inject_fraud_pattern("amount_spike")

# COMMAND ----------

# MAGIC %md ### 6.5 Legit look-alike: in-app micro-payment burst (not fraud)

# COMMAND ----------

inject_fraud_pattern("legit_burst")
time.sleep(10)
for q in route_queries.values():
    show_rtm_metrics(q)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Stop, then analyze
# MAGIC Stop the RTM queries first, so the batch analysis below has free task slots, then read the decision topics back
# MAGIC from Kafka and join them with the generator's labels.

# COMMAND ----------

for q in spark.streams.active:
    q.stop()
flush_labels()

_dec_schema = ("txn_id string, customer_id string, amount double, payment_type string, dest_country string, "
               "txn_count_5m long, amount_z double, is_new_dest boolean, rule_score int, reasons array<string>, "
               "decision string, processing_latency_ms long")
rtm01_decisions = (spark.read.format("kafka").options(**KAFKA_OPTS)
                   .option("subscribe", ",".join(decision_topics.values())).option("startingOffsets", "earliest").load()
                   .select(F.from_json(F.col("value").cast("string"), _dec_schema).alias("d")).select("d.*")
                   .join(spark.table(LABELS).select("txn_id", "pattern"), "txn_id", "left")
                   .withColumn("pattern", F.coalesce("pattern", F.lit("normal"))))
rtm01_decisions.createOrReplaceTempView("rtm01_decisions")

# COMMAND ----------

# DBTITLE 1,7.1 Decisions by injected pattern
display(spark.sql("""SELECT pattern, decision, count(*) AS n, round(avg(rule_score), 1) AS avg_score,
                            percentile_approx(processing_latency_ms, 0.5) AS p50_ms
                     FROM rtm01_decisions GROUP BY ALL ORDER BY pattern, decision"""))

# COMMAND ----------

# DBTITLE 1,7.2 Flagged payments with reasons
display(spark.sql("""SELECT pattern, customer_id, amount, payment_type, dest_country, txn_count_5m,
                            round(amount_z, 1) AS amount_z, is_new_dest, rule_score, reasons, decision
                     FROM rtm01_decisions WHERE decision <> 'APPROVE' ORDER BY rule_score DESC LIMIT 50"""))

# COMMAND ----------

# MAGIC %md
# MAGIC The rules are explainable but blunt. Look for **legit look-alikes** above: in-app bursts, a large family
# MAGIC remittance to a high-risk country, travel spend abroad. **02_ml_lakebase** replaces the hand-tuned points with a model
# MAGIC and writes features and decisions to Lakebase with the managed sink.

# COMMAND ----------

# MAGIC %md ## 8 · Cleanup

# COMMAND ----------

for q in spark.streams.active:
    q.stop()
dbutils.fs.rm(CKPT, True)
print("stopped all queries and cleared checkpoints")
