"""Serverless variant of the DIY track: Real-Time Mode inside a continuous Lakeflow pipeline (no clusters).

Kafka payments -> per-customer transformWithState -> rules -> Kafka decisions topic.

It uses the same core as 01_rules_kafka (`resources/rtm_fraud_core.py`). Trade-off vs the classic notebooks:
- no clusters to size or manage, and serverless networking;
- RTM in pipelines supports Kafka and ForEach sinks only. The managed Lakebase sink (`format("postgresql")`) is not
  supported in Lakeflow pipelines, so this variant writes decisions to Kafka. Land them in Lakebase from there if needed.

Pipeline configuration keys (set by resources/rtm_fraud_serverless.pipeline.yml):
  rtm_fraud.catalog, rtm_fraud.schema, rtm_fraud.kafka_connection, rtm_fraud.service_credential, rtm_fraud.kafka_topic
"""

from databricks.sdk import WorkspaceClient
from pyspark import cloudpickle
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.functions import udf

import resources.rtm_fraud_core as core

cloudpickle.register_pickle_by_value(core)

conf = spark.conf  # noqa: F821  (provided by the pipeline runtime)
catalog = conf.get("rtm_fraud.catalog")
schema = conf.get("rtm_fraud.schema")
topic = conf.get("rtm_fraud.kafka_topic")
credential = conf.get("rtm_fraud.service_credential")
bootstrap = WorkspaceClient().connections.get(conf.get("rtm_fraud.kafka_connection")).options["bootstrap_servers"]
KAFKA = {"kafka.bootstrap.servers": bootstrap, "databricks.serviceCredential": credential}

customers = core.local_customers(spark, f"`{catalog}`.`{schema}`.customers")  # noqa: F821  (local relation, broadcast-joined)


@udf(T.StructType([T.StructField("rule_score", T.IntegerType()), T.StructField("reasons", T.ArrayType(T.StringType()))]))
def score(amount, payment_type, category, dest, home, count_5m, n, mean, std, is_new_dest):
    pts, why, _z = core.rule_points(amount, payment_type, category, dest, home, count_5m, n, mean, std, is_new_dest)
    return pts, why


dp.create_sink("decisions_kafka", "kafka", {**KAFKA, "topic": f"{topic}-decisions"})


@dp.update_flow(
    name="rtm_fraud_rules_flow",
    target="decisions_kafka",
    spark_conf={"pipelines.trigger": "RealTime", "pipelines.trigger.interval": "5 minutes",
                "spark.sql.shuffle.partitions": "4"})
def rtm_fraud_rules_flow():
    payments = (spark.readStream.format("kafka").options(**KAFKA)  # noqa: F821
                .option("subscribe", topic).option("startingOffsets", "latest").option("maxPartitions", "2").load()
                .select(F.from_json(F.col("value").cast("string"), core.PAYMENT_SCHEMA).alias("p"),
                        F.col("timestamp").alias("kafka_ts"))
                .select("p.*", "kafka_ts")
                .where(F.col("txn_id").isNotNull() & ~F.col("customer_id").startswith("probe")
                       & ~F.col("customer_id").startswith("warm_")
                       & ~F.coalesce(F.col("merchant_category"), F.lit("")).isin("marker", "probe"))
                .withColumn("event_ts", F.to_timestamp("event_time")))
    state = (payments.groupBy("customer_id")
             .transformWithState(statefulProcessor=core.CustomerStateProcessor(),
                                 outputStructType=core.STATE_OUTPUT_SCHEMA, outputMode="Update",
                                 timeMode="processingTime"))
    s = (core.enrich_with_customers(state, customers)
         .withColumn("_s", score("amount", "payment_type", "merchant_category", "dest_country", "home_country",
                                 "txn_count_5m", "amount_n", "amount_mean", "amount_std", "is_new_dest"))
         .withColumn("decision", F.when(F.col("_s.rule_score") >= core.DECLINE_AT, "DECLINE")
                     .when(F.col("_s.rule_score") >= core.STEP_UP_AT, "STEP_UP").otherwise("APPROVE"))
         .withColumn("decision_ts", core.wallclock_ts()))
    return s.select(
        F.col("customer_id").alias("key"),
        F.to_json(F.struct("txn_id", "customer_id", "amount", "dest_country", "txn_count_5m", "amount_sum_10m",
                           F.col("_s.rule_score").alias("rule_score"), F.col("_s.reasons").alias("reasons"),
                           "decision", "event_ts", "kafka_ts", "decision_ts",
                           (F.unix_millis("decision_ts") - F.unix_millis("kafka_ts")).alias("processing_latency_ms"),
                           F.lit("serverless_pipeline").alias("track"))).alias("value"))
