# Databricks notebook source
# MAGIC %md
# MAGIC # Shared configuration (`%run ./resources/00_config`)
# MAGIC
# MAGIC Loaded by the RTM notebooks. It:
# MAGIC 1. checks the cluster is set up for **Real-Time Mode** (RTM);
# MAGIC 2. resolves **Kafka** from a Unity Catalog connection and authenticates with a UC **service credential**
# MAGIC    (no secrets or broker addresses in notebooks);
# MAGIC 3. defines the **shared payment event schema**. The Feature Views track and the fraud
# MAGIC    console use the same schema, so every track scores identical traffic;
# MAGIC 4. defines topics, the Lakebase sink target, and the checkpoint volume.
# MAGIC
# MAGIC The parent notebook must define these widgets: `catalog`, `schema`, `kafka_connection`, `service_credential`,
# MAGIC `kafka_topic`, `lakebase_project`.

# COMMAND ----------

# MAGIC %pip install -q confluent-kafka aws-msk-iam-sasl-signer-python "psycopg[binary]" "databricks-sdk>=0.70"

# COMMAND ----------

import os
import re

import requests
from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F
from pyspark.sql import types as T

w = WorkspaceClient()

# COMMAND ----------

# MAGIC %md ## 1 · Real-Time Mode check

# COMMAND ----------

try:
    rtm_enabled = spark.conf.get("spark.databricks.streaming.realTimeMode.enabled", "false") == "true"
except Exception:  # serverless notebooks/jobs do not expose this conf (RTM there runs only in Lakeflow pipelines)
    rtm_enabled = False
print(f"Real-Time Mode enabled: {rtm_enabled}")
if not rtm_enabled:
    print("""WARNING: Real-Time Mode is not enabled on this cluster. Required cluster settings (see README):
  - Databricks Runtime 19.x, access mode Dedicated, Photon OFF, autoscaling OFF, on-demand instances
  - Spark conf: spark.databricks.streaming.realTimeMode.enabled true""")

# Low-latency tuning for Python stateful processing at modest event rates (classic RTM only; ignored elsewhere).
# Row-based Python transformWithState buffers input up to inputBatchIntervalMs (default 50 ms) before calling the
# Python worker; at low throughput that is pure waiting. Lower it to trade a little efficiency for latency.
# NOTE: from the internal RTM runbook; confirm it is publicly documented before publishing.
LOW_LATENCY_CONF = {"spark.databricks.streaming.realTimeMode.transformWithState.pyspark.inputBatchIntervalMs": "5"}
if rtm_enabled:
    for _k, _v in LOW_LATENCY_CONF.items():
        try:
            spark.conf.set(_k, _v)
        except Exception as _e:  # not settable on this runtime/compute
            print(f"could not set {_k}: {type(_e).__name__}")

_active = [q.name or str(q.id) for q in spark.streams.active]
if _active:
    print(f"NOTE: {len(_active)} streaming queries already running in this session: {_active}. In Real-Time Mode each "
          "holds task slots for its lifetime; stop them (or use a separate cluster) if new queries fail with "
          "CONCURRENT_SCHEDULER_INSUFFICIENT_SLOT.")

# COMMAND ----------

# MAGIC %md ## 2 · Names, Kafka, Lakebase

# COMMAND ----------

def _w(name: str, default: str = "") -> str:
    try:
        return dbutils.widgets.get(name).strip() or default
    except Exception:
        return default

username = spark.sql("SELECT current_user()").first()[0]
user_slug = re.sub(r"[^a-z0-9]+", "_", username.split("@")[0].lower()).strip("_")

catalog = _w("catalog", "fins_industry_solutions")
schema = _w("schema", f"rtm_fraud_{user_slug}")
kafka_connection = _w("kafka_connection", "msk_kafka")
service_credential = _w("service_credential", "msk_kafka")
kafka_topic = _w("kafka_topic", f"rtm-fraud-payments-{user_slug}")  # same default as the bundle
lakebase_project = _w("lakebase_project", "rtm-fraud")
aws_region = _w("aws_region", "us-west-2")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.checkpoints")
checkpoint_root = f"/Volumes/{catalog}/{schema}/checkpoints"

# Kafka: bootstrap servers come from the UC connection; Databricks mints the MSK IAM token from the service
# credential. Do NOT also set kafka.security.protocol / kafka.sasl.mechanism. Those conflict with
# databricks.serviceCredential.
kafka_bootstrap = w.connections.get(kafka_connection).options["bootstrap_servers"]
# Short id of the Kafka cluster behind the connection. Offsets only mean something on one cluster, so long-running
# queries key their checkpoints by it: repointing the connection at a new cluster starts a fresh checkpoint.
kafka_cluster_id = __import__("hashlib").sha1(
    ",".join(sorted(h.strip() for h in kafka_bootstrap.split(","))).encode()).hexdigest()[:8]
KAFKA_OPTS = {
    "kafka.bootstrap.servers": kafka_bootstrap,
    "databricks.serviceCredential": service_credential,
}

# Decision topics (Kafka routing, 01_rules_kafka). Payments themselves go to kafka_topic.
decision_topics = {d: f"{kafka_topic}-{d.lower().replace('_', '-')}" for d in ("APPROVE", "STEP_UP", "DECLINE")}

# Lakebase target for the managed streaming sink: format("postgresql") takes "<project>.<branch>.<endpoint>".
lakebase_endpoint_name = f"projects/{lakebase_project}/branches/production/endpoints/primary"
lakebase_sink_endpoint = f"{lakebase_project}.production.primary"
lakebase_database = "databricks_postgres"
lakebase_pg_schema = "rtm_diy"
# Managed sink flushes when `batchsize` rows (default 1000) or `batchinterval` (default 100 ms) is reached; for
# real-time decisions lower the interval so each row is committed within ~10 ms of being scored.
LAKEBASE_SINK_LOW_LATENCY = {"batchinterval": "10 milliseconds"}


# COMMAND ----------

# MAGIC %md ## 3 · Shared payment event schema
# MAGIC Key = `customer_id`. `event_time` is an ISO-8601 UTC string with milliseconds (`...Z`).
# MAGIC The same JSON Schema is registered by the Feature Views track's Stream (contracts/payment_event.schema.json).
# MAGIC
# MAGIC Non-payment records on the topic are dropped by `read_payments()`: freshness probes (`probe_*`),
# MAGIC keep-warm events (`warm_*`) and benchmark markers (`merchant_category = 'marker'`).

# COMMAND ----------

import resources.rtm_fraud_core as _core
from pyspark import cloudpickle as _cloudpickle
from resources.rtm_fraud_core import *  # noqa: F401,F403  shared schema, state, rules, model features

# Ship the core module to executors by value (UDFs and the transformWithState processor reference it), so executors
# never need the notebook's directory on their Python path.
_cloudpickle.register_pickle_by_value(_core)


# >>> how:diy_read
def read_payments(starting_offsets: str = "latest", max_partitions: int | None = None):
    """Kafka -> parsed payment rows (+ kafka_ts), with probe/warm/marker records filtered out."""
    reader = (spark.readStream.format("kafka").options(**KAFKA_OPTS)
              .option("subscribe", kafka_topic).option("startingOffsets", starting_offsets))
    if max_partitions:
        reader = reader.option("maxPartitions", str(max_partitions))
    return (reader.load()
            .select(F.from_json(F.col("value").cast("string"), PAYMENT_SCHEMA).alias("p"),
                    F.col("timestamp").alias("kafka_ts"))
            .select("p.*", "kafka_ts")
            .where(F.col("txn_id").isNotNull() & F.col("customer_id").isNotNull())
            .where(~F.col("customer_id").startswith("probe") & ~F.col("customer_id").startswith("warm_"))
            .where(~F.coalesce(F.col("merchant_category"), F.lit("")).isin("marker", "probe"))
            .withColumn("event_ts", F.to_timestamp("event_time")))
# <<< how:diy_read

# COMMAND ----------

# MAGIC %md ## 4 · Helpers: MSK admin (topic creation), Lakebase connection (driver-side reads)

# COMMAND ----------

def load_temp_aws_creds() -> None:
    """Temporary AWS credentials from the UC service credential (for the driver-side Kafka admin/producer)."""
    r = requests.post(f"{w.config.host}/api/2.1/unity-catalog/temporary-service-credentials",
                      headers={**w.config.authenticate(), "Content-Type": "application/json"},
                      json={"credential_name": service_credential}, timeout=30)
    r.raise_for_status()
    c = r.json()["aws_temp_credentials"]
    os.environ.update(AWS_ACCESS_KEY_ID=c["access_key_id"], AWS_SECRET_ACCESS_KEY=c["secret_access_key"],
                      AWS_SESSION_TOKEN=c["session_token"], AWS_REGION=aws_region)


def kafka_client_conf() -> dict:
    """confluent-kafka config for MSK IAM (OAUTHBEARER), refreshing creds on every token mint."""
    from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

    def _oauth_cb(_cfg):
        load_temp_aws_creds()
        token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(aws_region)
        return token, expiry_ms / 1000.0

    load_temp_aws_creds()
    return {"bootstrap.servers": kafka_bootstrap, "security.protocol": "SASL_SSL",
            "sasl.mechanism": "OAUTHBEARER", "oauth_cb": _oauth_cb}


def ensure_topics(topics, partitions: int = 6, replication: int = 3) -> None:
    """Create topics if missing (idempotent). MSK auto-create is usually off."""
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient(kafka_client_conf())
    existing = set(admin.list_topics(timeout=30).topics)
    todo = [t for t in topics if t not in existing]
    for t, f in (admin.create_topics([NewTopic(t, partitions, replication) for t in todo]).items() if todo else []):
        f.result(timeout=60)
        print(f"created topic {t}")
    print("topics ready:", list(topics))


def ensure_lakebase_project() -> None:
    """Create the Lakebase Autoscaling project if it does not exist (scale-to-zero by default)."""
    from databricks.sdk.service import postgres as pg
    try:
        w.postgres.get_project(name=f"projects/{lakebase_project}")
        print(f"Lakebase project {lakebase_project} exists.")
    except Exception:
        print(f"Creating Lakebase project {lakebase_project} (a few minutes)...")
        w.postgres.create_project(project=pg.Project(), project_id=lakebase_project).wait()
    with lakebase_connect() as c:
        c.execute(f"CREATE SCHEMA IF NOT EXISTS {lakebase_pg_schema}")


def ensure_decisions_table(table: str) -> None:
    """Pre-create the decisions table with commit_ts DEFAULT clock_timestamp(): Lakebase stamps the real commit time.

    The managed sink writes only the DataFrame's columns, so commit_ts is filled by the database. It is the DIY
    counterpart of the Feature Views online table's commit_time. Existing tables just get the column added.
    """
    with lakebase_connect() as c:
        c.execute(f"CREATE SCHEMA IF NOT EXISTS {lakebase_pg_schema}")
        c.execute(DECISIONS_DDL.format(t=table, n=table.replace(".", "_")))


def lakebase_connect():
    """Driver-side psycopg connection to the Lakebase sink target (setup and reads only; the stream uses the sink)."""
    import psycopg
    host = w.postgres.get_endpoint(name=lakebase_endpoint_name).status.hosts.host
    token = w.postgres.generate_database_credential(endpoint=lakebase_endpoint_name).token
    return psycopg.connect(host=host, dbname=lakebase_database, user=username, password=token,
                           sslmode="require", autocommit=True)

# COMMAND ----------

print(f"""Configuration
  catalog.schema     {catalog}.{schema}
  checkpoints        {checkpoint_root}
  Kafka connection   {kafka_connection} (credential {service_credential})
  payments topic     {kafka_topic}
  decision topics    {', '.join(decision_topics.values())}
  Lakebase sink      {lakebase_sink_endpoint} / {lakebase_database}.{lakebase_pg_schema}
RTM sizing: all stages run at once. Task slots needed per query = source partitions + shuffle partitions
  (spark.sql.shuffle.partitions = {spark.conf.get('spark.sql.shuffle.partitions')}).""")
