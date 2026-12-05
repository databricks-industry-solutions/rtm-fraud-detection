# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Part 2 · 07 · Kafka topic and payment event producer
# MAGIC Every Lakeshore Bank payment becomes one Kafka record on `fins-payment-events`, keyed by
# MAGIC `customer_id`, with a JSON value:
# MAGIC
# MAGIC `{"txn_id", "customer_id", "account_id", "event_time", "amount", "payment_type", "merchant_category", "origin_country", "dest_country"}`
# MAGIC
# MAGIC | Mode | What it does | When |
# MAGIC |---|---|---|
# MAGIC | `topic` | creates the topic (6 partitions, RF 3) and lets the app produce to it | before notebook 08 |
# MAGIC | `replay` | completes the Stream backfill of `payment_events_history` and verifies it | after 08 |
# MAGIC | `bounded` | produces `num_events` live payments, with a few card-testing bursts | after 08 |
# MAGIC | `continuous` | paced live payments for `duration_sec` (demo traffic, freshness tests) | after 08 |
# MAGIC
# MAGIC **Order matters.** The Stream's ingestion and Real-Time Mode pipelines start at the **latest** Kafka
# MAGIC offset, so nothing is produced until notebook 08 reports them RUNNING. Every producing mode first sends
# MAGIC a probe and waits until it lands in the ingestion table, so no event falls in the start-up gap.
# MAGIC
# MAGIC **Auth.** Spark writes use `databricks.serviceCredential` (MSK IAM through the UC service credential).
# MAGIC Topic admin and the paced producer use temporary AWS credentials from the same service credential
# MAGIC with the MSK IAM signer. No keys are stored anywhere.

# COMMAND ----------
# MAGIC %pip install confluent-kafka aws-msk-iam-sasl-signer-python "databricks-sdk>=0.138.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys, re, json, time, uuid
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("kafka_connection", "msk_kafka")
dbutils.widgets.text("service_credential", "msk_kafka")
dbutils.widgets.text("topic", "fins-payment-events")
dbutils.widgets.text("app_name", "")   # topic mode: grant this app ACCESS on the service credential
dbutils.widgets.dropdown("mode", "bounded", ["topic", "replay", "bounded", "continuous"])
dbutils.widgets.text("num_events", "20000")
dbutils.widgets.text("events_per_sec", "25")
dbutils.widgets.text("duration_sec", "300")
dbutils.widgets.text("backfill_wait_min", "90")
dbutils.widgets.dropdown("replay_fallback", "false", ["true", "false"])

conn_name = dbutils.widgets.get("kafka_connection").strip()
service_credential = dbutils.widgets.get("service_credential").strip()
topic = dbutils.widgets.get("topic").strip()
mode = dbutils.widgets.get("mode")
num_events = int(dbutils.widgets.get("num_events"))
events_per_sec = max(1, int(dbutils.widgets.get("events_per_sec")))
duration_sec = int(dbutils.widgets.get("duration_sec"))
BACKFILL_WAIT_MIN = int(dbutils.widgets.get("backfill_wait_min"))
REPLAY_FALLBACK = dbutils.widgets.get("replay_fallback") == "true"
HISTORY = f"`{catalog}`.`{schema}`.{fc.HISTORY}"
INGEST = f"`{catalog}`.`{schema}`.{fc.INGEST}"

import requests
from datetime import datetime, timedelta, timezone
from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F

w = WorkspaceClient()
BOOTSTRAP = dict(w.connections.get(name=conn_name).options or {})["bootstrap_servers"]
REGION = (re.search(r"\.([a-z]{2}-[a-z]+-\d)\.amazonaws\.com", BOOTSTRAP) or [None, "us-west-2"])[1]
print(f"mode={mode} topic={topic} bootstrap={BOOTSTRAP} region={REGION}")

# Spark Kafka sink options: bootstrap + service credential only (adding kafka.security.protocol or
# kafka.sasl.mechanism next to a service credential is rejected as conflicting).
KAFKA_OPTS = {
    "kafka.bootstrap.servers": BOOTSTRAP,
    "databricks.serviceCredential": service_credential,
    "kafka.request.timeout.ms": "60000",
    "kafka.delivery.timeout.ms": "300000",
    "kafka.max.block.ms": "300000",
    "kafka.retries": "20",
}


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

# COMMAND ----------
# MAGIC %md ## MSK IAM for the admin client and the paced producer

# COMMAND ----------
def _load_temp_creds():
    """Refresh temporary AWS credentials from the UC service credential before every token mint."""
    resp = requests.post(
        f"{w.config.host}/api/2.1/unity-catalog/temporary-service-credentials",
        headers={**w.config.authenticate(), "Content-Type": "application/json"},
        json={"credential_name": service_credential}, timeout=30)
    resp.raise_for_status()
    creds = resp.json()["aws_temp_credentials"]
    os.environ["AWS_ACCESS_KEY_ID"] = creds["access_key_id"]
    os.environ["AWS_SECRET_ACCESS_KEY"] = creds["secret_access_key"]
    os.environ["AWS_SESSION_TOKEN"] = creds["session_token"]
    os.environ["AWS_REGION"] = REGION


from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic


def _oauth_cb(_cfg):
    _load_temp_creds()
    token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(REGION)
    return token, expiry_ms / 1000.0


IAM = {"bootstrap.servers": BOOTSTRAP, "security.protocol": "SASL_SSL",
       "sasl.mechanism": "OAUTHBEARER", "oauth_cb": _oauth_cb}

# COMMAND ----------
# MAGIC %md ## Mode `topic`: create the topic (idempotent) and let the app produce
# MAGIC The MSK cluster has auto-create off, so the topic must exist before notebook 08 subscribes. The app
# MAGIC produces payments itself through the same service credential; a bundle cannot bind a service
# MAGIC credential to an app, so the app service principal gets `ACCESS` here.

# COMMAND ----------
if mode == "topic":
    admin = AdminClient(IAM)
    if topic in admin.list_topics(timeout=15).topics:
        print(f"Topic '{topic}' already exists.")
    else:
        for t, fut in admin.create_topics([NewTopic(topic, num_partitions=6, replication_factor=3)]).items():
            fut.result(timeout=30)
            print(f"Created topic '{t}' (6 partitions, RF 3).")

    app_name = dbutils.widgets.get("app_name").strip()
    if app_name:
        try:
            app_sp = w.apps.get(name=app_name).service_principal_client_id
            path = f"/api/2.1/unity-catalog/permissions/credential/{service_credential}"
            w.api_client.do("PATCH", path, body={"changes": [{"principal": app_sp, "add": ["ACCESS"]}]})
            print(f"App {app_name} ({app_sp}) has ACCESS on service credential {service_credential}.")
            # The app reads the bootstrap servers from the Kafka connection.
            spark.sql(f"GRANT USE CONNECTION ON CONNECTION `{conn_name}` TO `{app_sp}`")
            print(f"App {app_name} has USE CONNECTION on {conn_name}.")
        except Exception as e:
            print(f"WARNING: could not grant ACCESS on {service_credential} to app {app_name}: "
                  f"{type(e).__name__}: {str(e)[:300]}\nThe app cannot produce to Kafka until the credential "
                  f"owner runs: databricks grants update credential {service_credential} "
                  "--json '{\"changes\":[{\"principal\":\"<app-sp-id>\",\"add\":[\"ACCESS\"]}]}'")
    dbutils.notebook.exit(f"Topic '{topic}' ready.")

# COMMAND ----------
# MAGIC %md ## Gate: prove the Stream reader is live before producing
# MAGIC RUNNING is not quite enough: the pipeline pins its "latest" offset on its first read, which can be
# MAGIC a minute after RUNNING. A probe that shows up in the ingestion table closes that gap.

# COMMAND ----------
producer = Producer({**IAM, "client.id": "fraud-fv-producer", "enable.idempotence": True, "acks": "all",
                     "linger.ms": 10, "batch.num.messages": 10000, "message.timeout.ms": 300000,
                     "request.timeout.ms": 60000})
delivery = {"ok": 0, "errors": []}


def _delivered(err, _msg):
    if err is not None:
        delivery["errors"].append(str(err))
    else:
        delivery["ok"] += 1


def produce(event):
    payload = json.dumps(event, separators=(",", ":")).encode()
    while True:
        try:
            producer.produce(topic, key=event["customer_id"].encode(), value=payload, on_delivery=_delivered)
            return
        except BufferError:
            producer.poll(0.1)


def wait_reader_live(timeout_min=15):
    probe_id = f"probe_{uuid.uuid4().hex}"
    start = time.time()
    while True:
        produce({"txn_id": probe_id, "customer_id": "probe", "account_id": "probe", "event_time": now_iso(),
                 "amount": 0.01, "payment_type": "ecommerce", "merchant_category": "probe",
                 "origin_country": "US", "dest_country": "US"})
        producer.flush(30)
        try:
            seen = spark.sql(f"SELECT count(*) FROM {INGEST} WHERE value.txn_id = '{probe_id}'").first()[0]
        except Exception:
            seen = 0                                   # ingestion table not materialized yet
        if seen:
            print(f"probe ingested after {int(time.time() - start)}s: the Stream reader is live")
            return
        if time.time() - start > timeout_min * 60:
            raise TimeoutError("probe not ingested; check that notebook 08 left the ingestion pipeline RUNNING")
        time.sleep(20)


wait_reader_live()

# COMMAND ----------
# MAGIC %md ## Mode `replay`: complete the Stream backfill of the 120-day history
# MAGIC The Stream was created with `StreamBackfillSource(payment_events_history)`. Its managed backfill job
# MAGIC merges the history into the ingestion table (`record_source = 'backfill'`, original timestamps) once
# MAGIC live ingestion overlaps the history range; the probe above is that overlap. The job runs hourly, so
# MAGIC this triggers it right away and waits. Training recomputes 30-day features point-in-time from these
# MAGIC rows, and the Sawtooth baseline (notebook 08, stage=sawtooth) is built from them.
# MAGIC
# MAGIC Do not replay history through Kafka instead: replayed rows carry today's record timestamp and
# MAGIC block the managed merge (txn_id dedup), so the Sawtooth baseline would start empty.

# COMMAND ----------
def history_backfilled():
    try:
        return spark.sql(f"SELECT count(*) FROM {INGEST} WHERE record_source = 'backfill'").first()[0]
    except Exception:
        return 0


if mode == "replay":
    expected = spark.table(HISTORY).count()
    backfill_job = w.api_client.do(          # REST: this notebook does not install the FE client
        "GET", f"/api/2.0/feature-engineering/streams/{catalog}.{schema}.{fc.STREAM}"
    )["ingestion_config"]["backfill_job_id"]
    got = history_backfilled()
    deadline = time.time() + BACKFILL_WAIT_MIN * 60
    can_trigger = True
    while got < expected and time.time() < deadline:
        if can_trigger:
            print(f"triggering the Stream backfill job {backfill_job}: {got:,} / {expected:,} merged so far")
            try:
                w.jobs.run_now(job_id=int(backfill_job)).result(timeout=timedelta(minutes=45))
            except Exception as e:
                # The managed backfill job may not be visible to the caller (the Jobs API reports
                # "does not exist" without view permission). It still runs on its own hourly schedule: wait.
                can_trigger = False
                print(f"cannot trigger backfill job {backfill_job} ({type(e).__name__}); waiting for its hourly run")
        else:
            print(f"waiting for the managed hourly backfill: {got:,} / {expected:,} merged so far")
        got = history_backfilled()
        if got < expected:
            time.sleep(60)          # the merge waits for the probe's overlap to be committed
    if got < expected and REPLAY_FALLBACK:
        print("WARNING: replaying history through Kafka; the Sawtooth baseline will not include it")
        seen = spark.table(INGEST).selectExpr("value.txn_id AS txn_id")
        missing = spark.table(HISTORY).join(seen, F.col("value.txn_id") == F.col("txn_id"), "left_anti")
        payload = F.struct(*[F.date_format("value.event_time", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias(c)
                             if c == "event_time" else F.col(f"value.{c}").alias(c) for c in fc.EVENT_FIELDS])
        (missing.select(F.col("key"), F.to_json(payload).alias("value"))
                .write.format("kafka").options(**KAFKA_OPTS).option("topic", topic).save())
    elif got < expected:
        raise TimeoutError(f"only {got:,}/{expected:,} history payments backfilled into {fc.INGEST}")
    print(f"history complete: {got:,} payments backfilled into {fc.INGEST}")

# COMMAND ----------
# MAGIC %md ## Live payments: everyday traffic plus occasional card-testing bursts

# COMMAND ----------
if mode in ("bounded", "continuous"):
    import random
    rng = random.Random(2026)
    pool = (spark.sql(f"""SELECT c.customer_id, c.home_country, a.account_id
                          FROM `{catalog}`.`{schema}`.{fc.CUSTOMERS} c
                          JOIN `{catalog}`.`{schema}`.{fc.ACCOUNTS} a
                            ON a.customer_id = c.customer_id AND a.product = 'checking'
                          ORDER BY xxhash64(c.customer_id) LIMIT 20000""").toPandas().to_dict("records"))
    TYPES = [("card_present", .45, 60.0), ("ecommerce", .30, 70.0), ("p2p_transfer", .12, 150.0),
             ("ach", .10, 250.0), ("wire", .03, 1500.0)]
    CATEGORY = {"card_present": "grocery", "ecommerce": "online_retail", "p2p_transfer": "p2p",
                "ach": "utilities", "wire": "wire_transfer"}

    def everyday(seq):
        c = pool[seq % len(pool)]
        r, acc = rng.random(), 0.0
        for kind, share, scale in TYPES:
            acc += share
            if r < acc:
                break
        return {"txn_id": f"txn_live_{seq}_{uuid.uuid4().hex[:8]}", "customer_id": c["customer_id"],
                "account_id": c["account_id"], "event_time": now_iso(),
                "amount": round(scale * rng.lognormvariate(0, 0.6), 2), "payment_type": kind,
                "merchant_category": CATEGORY[kind], "origin_country": c["home_country"],
                "dest_country": c["home_country"]}

    def card_test_burst(seq, n=8):
        c = pool[(seq * 7919) % len(pool)]
        return [{"txn_id": f"txn_live_ct_{seq}_{i}_{uuid.uuid4().hex[:6]}", "customer_id": c["customer_id"],
                 "account_id": c["account_id"], "event_time": now_iso(),
                 "amount": round(rng.uniform(0.5, 5.0), 2), "payment_type": "ecommerce",
                 "merchant_category": "digital_goods", "origin_country": c["home_country"],
                 "dest_country": "NL"} for i in range(n)]

if mode == "bounded":
    t0 = time.time()
    for seq in range(num_events):
        produce(everyday(seq))
        if seq % 2500 == 0 and seq:
            for e in card_test_burst(seq):
                produce(e)
        if seq % 1000 == 0:
            producer.poll(0)
    remaining = producer.flush(120)
    if remaining or delivery["errors"]:
        raise RuntimeError(f"{remaining} undelivered; first error: {delivery['errors'][:1]}")
    print(f"produced {delivery['ok']:,} payments to '{topic}' in {time.time() - t0:.0f}s")

if mode == "continuous":
    # One persistent producer on the driver, paced to events_per_sec and bounded by duration_sec, so a
    # forgotten demo stops itself. A card-testing burst every ~60 s gives the live features something to catch.
    started = time.monotonic()
    next_emit, seq, last_burst = started, 0, started
    while time.monotonic() - started < duration_sec:
        now = time.monotonic()
        if now < next_emit:
            producer.poll(0)
            time.sleep(min(0.02, next_emit - now))
            continue
        batch = min(events_per_sec, max(1, int((now - next_emit) * events_per_sec) + 1))
        for _ in range(batch):
            produce(everyday(seq))
            seq += 1
        if now - last_burst >= 60:
            for e in card_test_burst(seq):
                produce(e)
            last_burst = now
        next_emit += batch / events_per_sec
        producer.poll(0)
        if delivery["errors"]:
            raise RuntimeError(f"Kafka delivery failed: {delivery['errors'][0]}")
    remaining = producer.flush(60)
    if remaining or delivery["errors"]:
        raise RuntimeError(f"{remaining} undelivered; first error: {delivery['errors'][:1]}")
    elapsed = time.monotonic() - started
    print(f"produced {delivery['ok']:,} payments over {elapsed:.0f}s ({delivery['ok'] / elapsed:.1f}/s, target {events_per_sec}/s)")
