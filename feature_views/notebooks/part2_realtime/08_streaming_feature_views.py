# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Part 2 · 08 · Streaming Feature Views over Kafka
# MAGIC Card testing happens in minutes. A daily batch feature sees none of it in time. One governed
# MAGIC **Stream**, `payment_events_stream`, reads every payment from Kafka into Delta and feeds five
# MAGIC streaming features in **Real-Time Mode**, all keyed on `value.customer_id`:
# MAGIC
# MAGIC | Feature | Function | Window | Catches |
# MAGIC |---|---|---|---|
# MAGIC | `customer_txn_count_5m` | Count | Rolling 5 min | card-testing bursts |
# MAGIC | `customer_amount_sum_10m` | Sum(amount) | Rolling 10 min | rapid draining |
# MAGIC | `customer_avg_amount_30d` | Avg(amount) | Sawtooth 30 days | the customer's normal amount |
# MAGIC | `customer_stddev_amount_30d` | StddevPop(amount) | Sawtooth 30 days | how much it varies |
# MAGIC | `customer_txn_count_30d` | Count | Sawtooth 30 days | enough history to trust the baseline |
# MAGIC
# MAGIC A **SawtoothWindow** combines a compacted 30-day baseline with a live leading edge, so a long window
# MAGIC stays fresh to the second. `StreamBackfillSource(payment_events_history)` gives the Stream 120 days of
# MAGIC history on day one, so training can recompute these features point-in-time.
# MAGIC
# MAGIC Rules: payload columns carry the `value.` prefix (leaf names at training and serving); streaming
# MAGIC features materialize **online only** with `StreamingMode()` into the same store as Part 1; the
# MAGIC pipelines start at the **latest** offset, so this notebook blocks until the ingestion and RTM
# MAGIC pipelines are RUNNING before any producer task runs.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0" "databricks-sdk>=0.138.0" "pg8000>=1.31"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys
from datetime import timedelta
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("kafka_connection", "msk_kafka")
dbutils.widgets.text("topic", "fins-payment-events")
dbutils.widgets.text("online_store_name", "fraudfv")
dbutils.widgets.text("app_name", "")       # app whose power controls start and stop the live pipelines
# stage=stream: Stream + Rolling features. stage=sawtooth: Sawtooth features, run only after the Stream
# backfill has landed (notebook 07 mode=replay), because the Sawtooth baseline is built from the history
# that is in the ingestion table when the feature is materialized.
dbutils.widgets.dropdown("stage", "stream", ["stream", "sawtooth"])
STAGE = dbutils.widgets.get("stage")
conn_name = dbutils.widgets.get("kafka_connection").strip()
topic = dbutils.widgets.get("topic").strip()
osn = dbutils.widgets.get("online_store_name").strip()
STREAM = f"{catalog}.{schema}.{fc.STREAM}"
INGEST = f"{catalog}.{schema}.{fc.INGEST}"
HISTORY = f"{catalog}.{schema}.{fc.HISTORY}"

from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities import (
    KafkaStreamConfig, KafkaSubscriptionMode, StreamConnectionConfig, DirectSchemas, SchemaConfig,
    IngestionConfig, IngestionDestination, StreamBackfillSource, StreamSource,
    AggregationFunction, Count, Sum, Avg, StddevPop, RollingWindow, SawtoothWindow,
    OnlineStoreConfig, OfflineStoreConfig, StreamingMode,
)
from databricks.sdk import WorkspaceClient
fe = FeatureEngineeringClient()
w = WorkspaceClient()

# COMMAND ----------
# MAGIC %md ## 1 · Register the Kafka topic as a governed Stream
# MAGIC Auth comes from the Unity Catalog Kafka connection (`msk_kafka`, MSK IAM). The JSON Schema declares
# MAGIC `event_time` as `date-time`, so the timeseries column is a TIMESTAMP, and `amount` as a number (DOUBLE).

# COMMAND ----------
# >>> how:stream
try:
    fe.get_stream(name=STREAM)
    print(f"Stream {STREAM} exists; reusing it")
except Exception:
    fe.create_stream(
        name=STREAM,                                   # catalog.schema.payment_events_stream
        source_config=KafkaStreamConfig(
            subscription_mode=KafkaSubscriptionMode(subscribe=topic)),
        connection_config=StreamConnectionConfig(uc_connection_name=conn_name),
        schema_config=DirectSchemas(payload_schema=SchemaConfig(json_schema=fc.PAYLOAD_JSON_SCHEMA)),
        ingestion_config=IngestionConfig(
            ingestion_destination=IngestionDestination(delta_table_name=INGEST),
            deduplication_columns=["value.txn_id"],
            # 120 days of payments, so Sawtooth features and training have history from day one.
            backfill_source=StreamBackfillSource(delta_table_name=HISTORY),
        ),
        description="Lakeshore Bank customer payments (Kafka fins-payment-events, key customer_id)",
    )
    print(f"Created Stream {STREAM}: Kafka {topic} -> {INGEST} (backfill {HISTORY})")
# <<< how:stream

# COMMAND ----------
# MAGIC %md ## 2 · Streaming features: Rolling for bursts, Sawtooth for the 30-day baseline

# COMMAND ----------
# >>> how:streaming_features
# A streaming Feature View: a Stream source, the entity and time columns, and an aggregation over a window.
def feature(name, description, function):
    return fc.get_or_create_feature(
        fe, catalog, schema, name, description=description, function=function,
        source=StreamSource(full_name=STREAM), entity=["value.customer_id"], timeseries_column="value.event_time")


rolling = [
    feature("customer_txn_count_5m", "Payments by the customer in the last 5 minutes",
            AggregationFunction(Count(input="value.txn_id"), RollingWindow(window_duration=timedelta(minutes=5)))),
    feature("customer_amount_sum_10m", "Amount paid by the customer in the last 10 minutes",
            AggregationFunction(Sum(input="value.amount"), RollingWindow(window_duration=timedelta(minutes=10)))),
]
# 30-day windows: compacted history (seeded by StreamBackfillSource(payment_events_history)) + a live edge.
thirty_days = SawtoothWindow(window_duration=timedelta(days=30))
sawtooth = [
    feature("customer_avg_amount_30d", "Average payment amount over 30 days, live leading edge",
            AggregationFunction(Avg(input="value.amount"), thirty_days)),
    feature("customer_stddev_amount_30d", "Standard deviation of payment amounts over 30 days",
            AggregationFunction(StddevPop(input="value.amount"), thirty_days)),
    feature("customer_txn_count_30d", "Payments by the customer over 30 days",
            AggregationFunction(Count(input="value.txn_id"), thirty_days)),
]

online = OnlineStoreConfig(catalog_name=catalog, schema_name=schema,
                           table_name_prefix="fraudstream", online_store_name=osn)
# Sawtooth keeps its compacted baseline offline and its leading edge online.
sawtooth_offline = OfflineStoreConfig(catalog_name=catalog, schema_name=schema, table_name_prefix="fraudsawoff")
# <<< how:streaming_features

# COMMAND ----------
# MAGIC %md ## 3 · Materialize online in Real-Time Mode, same store as Part 1

# COMMAND ----------
batch_stores = {m.online_store_config.online_store_name
                for n in fc.BATCH
                for m in fe.list_materialized_features(feature_name=f"{catalog}.{schema}.{n}")
                if m.is_online and getattr(m, "online_store_config", None)}
if batch_stores and batch_stores != {osn}:
    raise ValueError(f"Part 1 features live in online store(s) {batch_stores}, not '{osn}'. Route-optimized "
                     "serving needs every feature of a model in ONE store; re-run with the same online_store_name.")


def is_online(feat):
    return any(m.is_online for m in fe.list_materialized_features(feature_name=feat.full_name))


todo = [f for f in rolling if not is_online(f)]
if STAGE == "stream" and todo:
    # Same source, entity and no filter: one call, one RTM pipeline for both rolling windows.
    fe.materialize_features(features=todo, online_config=online, trigger=StreamingMode(),
                            tags=fc.tags("fraud-fv"))
    print("RTM materialized", [f.full_name.split(".")[-1] for f in todo])

todo = [f for f in sawtooth if not is_online(f)]
if STAGE == "sawtooth" and todo:
    backfilled = spark.sql(f"SELECT count(*) FROM {INGEST} WHERE record_source = 'backfill'").first()[0]
    expected = spark.table(HISTORY).count()
    if backfilled < expected:
        raise RuntimeError(f"only {backfilled:,}/{expected:,} history rows backfilled into {INGEST}; run "
                           "notebook 07 with mode=replay first, or the Sawtooth baseline starts empty")
    try:
        fe.materialize_features(features=todo, offline_config=sawtooth_offline, online_config=online,
                                trigger=StreamingMode(), tags=fc.tags("fraud-fv-sawtooth"))
        print("Sawtooth materialized", [f.full_name.split(".")[-1] for f in todo])
    except Exception as e:
        # Some releases accept one Sawtooth feature per call: fall back to one call each.
        print(f"grouped Sawtooth materialization rejected ({type(e).__name__}: {str(e)[:200]}); one per call")
        for f in todo:
            if not is_online(f):
                fe.materialize_features(features=[f], offline_config=sawtooth_offline, online_config=online,
                                        trigger=StreamingMode(), tags=fc.tags("fraud-fv-sawtooth"))
                print("Sawtooth materialized", f.full_name.split(".")[-1])

# COMMAND ----------
# MAGIC %md ## 4 · Block until the ingestion and Real-Time Mode pipelines are RUNNING
# MAGIC Kafka ingestion and streaming materialization start at the latest offset, so the producer tasks
# MAGIC (`depends_on` this one) only start once every pipeline is live. RTM pipelines are provisioned
# MAGIC asynchronously, often 10 or more minutes after `materialize_features`.

# COMMAND ----------
ingestion_pid = fe.get_stream(name=STREAM).ingestion_config.ingestion_pipeline_id
print("ingestion pipeline:", ingestion_pid)


def live_pipelines():
    """Ingestion pipeline + every RTM pipeline; complete once each streaming feature has one."""
    names = fc.ROLLING if STAGE == "stream" else fc.STREAMING
    per_feature = {name: {m["pipeline_id"] for m in fc.materializations(w, catalog, schema, name)
                          if m.get("streaming_mode") and m.get("pipeline_id")}
                   for name in names}
    ids = {ingestion_pid}.union(*per_feature.values())
    return ids, all(per_feature.values())


live = fc.wait_pipelines_running(w, live_pipelines, timeout_min=45)
dbutils.jobs.taskValues.set("ingestion_pipeline_id", ingestion_pid)
print(f"Ingestion + {len(live) - 1} RTM pipeline(s) RUNNING: safe to produce (notebook 07).")

# COMMAND ----------
# MAGIC %md ## 4b · Sawtooth baseline: make sure its batch job has built the 30-day history
# MAGIC Each Sawtooth feature also gets a managed batch job that compacts the ingestion table into daily
# MAGIC partial aggregates and publishes them online. Wait for its first run; rerun it if that run failed.

# COMMAND ----------
if STAGE == "sawtooth":
    import time
    from databricks.sdk.service.jobs import RunResultState
    saw_jobs = {m["job_id"] for n in fc.SAWTOOTH for m in fc.materializations(w, catalog, schema, n)
                if not m.get("streaming_mode") and m.get("job_id")}
    for job_id in sorted(saw_jobs):
        deadline = time.time() + 45 * 60
        try:
            list(w.jobs.list_runs(job_id=int(job_id), limit=1))
        except Exception as e:
            if "does not exist" not in str(e):
                raise
            # Feature Store can run this job out of sight of the Jobs API; the baseline check below verifies it.
            print(f"Sawtooth batch job {job_id} is not visible to the Jobs API: checking its baseline table instead")
            continue
        while True:
            runs = list(w.jobs.list_runs(job_id=int(job_id), limit=1))
            active = runs and runs[0].state.life_cycle_state.value in ("PENDING", "QUEUED", "RUNNING", "TERMINATING")
            if not active or time.time() > deadline:
                break
            time.sleep(30)
        ok = runs and runs[0].state.result_state == RunResultState.SUCCESS
        if not ok:
            print(f"Sawtooth batch job {job_id}: no successful run yet; running it now")
            w.jobs.run_now(job_id=int(job_id)).result(timeout=timedelta(minutes=45))
        print(f"Sawtooth batch job {job_id}: baseline built")
    offline = spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}` LIKE '{fc.PREFIX_SAWTOOTH_OFFLINE}*_partial_aggregates'").collect()
    for t in offline:
        n = spark.table(f"`{catalog}`.`{schema}`.{t.tableName}").select("customer_id").distinct().count()
        print(f"{t.tableName}: {n:,} customers with a 30-day baseline")
        if n < 1000:
            raise RuntimeError(f"Sawtooth baseline {t.tableName} has only {n} customers; check the Stream backfill")

# COMMAND ----------
# MAGIC %md ## 5 · Let the app start and stop the live demo
# MAGIC The app's power controls run as its service principal: they start and stop the live pipelines and
# MAGIC pause the Lakebase compute and the batch materialization schedules. The service principal needs
# MAGIC `CAN_RUN` on each live pipeline, `CAN_MANAGE` on each batch materialization job and `CAN_MANAGE` on the
# MAGIC Lakebase project. Re-run this cell after re-materializing a feature: it gets a new pipeline or job.

# COMMAND ----------
from databricks.sdk.service.pipelines import PipelineAccessControlRequest, PipelinePermissionLevel
from databricks.sdk.service.jobs import JobAccessControlRequest, JobPermissionLevel

app_name = dbutils.widgets.get("app_name").strip()
app_sp = None
if app_name:
    try:
        app_sp = w.apps.get(name=app_name).service_principal_client_id
    except Exception as e:
        print(f"App {app_name} not found ({type(e).__name__}); deploy the bundle, then re-run this cell.")
if app_sp:
    jobs = set()
    for name in fc.BATCH + fc.SAWTOOTH:
        jobs |= {m["job_id"] for m in fc.materializations(w, catalog, schema, name)
                 if not m.get("streaming_mode") and m.get("job_id")}
    for p in sorted(live):
        w.pipelines.update_permissions(pipeline_id=p, access_control_list=[PipelineAccessControlRequest(
            service_principal_name=app_sp, permission_level=PipelinePermissionLevel.CAN_RUN)])
    granted_jobs = 0
    for j in sorted(jobs):
        # Feature Store may run a materialization job that the Jobs API does not show ("does not exist"); the app
        # skips those too, so there is nothing to grant.
        try:
            w.jobs.update_permissions(job_id=str(j), access_control_list=[JobAccessControlRequest(
                service_principal_name=app_sp, permission_level=JobPermissionLevel.CAN_MANAGE)])
            granted_jobs += 1
        except Exception as e:
            if "does not exist" not in str(e):
                raise
            print(f"materialization job {j} is not visible to the Jobs API: skipped")
    try:
        w.api_client.do("PATCH", f"/api/2.0/permissions/database-projects/{osn}", body={"access_control_list": [
            {"service_principal_name": app_sp, "permission_level": "CAN_MANAGE"}]})
        lakebase = f"CAN_MANAGE on Lakebase project {osn}"
    except Exception as e:
        lakebase = f"no Lakebase grant ({type(e).__name__})"
    # The app reads its customer pool from the artifacts volume (a SQL warehouse is only an optional fallback).
    spark.sql(f"GRANT USE CATALOG ON CATALOG `{catalog}` TO `{app_sp}`")
    # READ VOLUME: the app reads its customer pool from the artifacts volume (no SQL warehouse needed).
    spark.sql(f"GRANT USE SCHEMA, SELECT, READ VOLUME ON SCHEMA `{catalog}`.`{schema}` TO `{app_sp}`")
    # Warm up and the freshness panel connect to the online store's Postgres as the app: give its service
    # principal a Postgres role (no superuser) with SELECT on the online tables.
    branch = f"projects/{osn}/branches/production"
    try:
        w.api_client.do("POST", f"/api/2.0/postgres/{branch}/roles", query={"role_id": f"app-{app_name}"[:63]},  # one per app
                        body={"spec": {"identity_type": "SERVICE_PRINCIPAL", "postgres_role": app_sp,
                                       "auth_method": "LAKEBASE_OAUTH_V1"}})
    except Exception as e:
        if "exist" not in str(e).lower():
            raise
    import pg8000.native
    endpoint = f"{branch}/endpoints/primary"
    ep_info = w.api_client.do("GET", f"/api/2.0/postgres/{endpoint}")
    if (ep_info.get("spec") or {}).get("disabled"):
        # The app's Turn off disables the store's compute. Warm up re-enables it; then re-run this cell.
        print(f"Lakebase endpoint {endpoint} is disabled: skipped the Postgres grants. Press Warm up in the app, "
              "then re-run this task.")
    else:
        token = w.api_client.do("POST", "/api/2.0/postgres/credentials", body={"endpoint": endpoint})["token"]
        pg = pg8000.native.Connection(user=w.current_user.me().user_name, password=token,
                                      host=ep_info["status"]["hosts"]["host"], database=catalog, ssl_context=True)
        for stmt in [f'GRANT CONNECT ON DATABASE "{catalog}" TO "{app_sp}"',
                     f'GRANT USAGE ON SCHEMA "{schema}" TO "{app_sp}"',
                     f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "{app_sp}"']:
            pg.run(stmt)
        pg.close()
        print(f"Postgres role {app_sp}: SELECT on the online tables in {catalog}.{schema}")
    print(f"Granted {app_name}: CAN_RUN on {len(live)} live pipelines, CAN_MANAGE on {granted_jobs} "
          f"materialization job(s), {lakebase}, USE SCHEMA and SELECT on {catalog}.{schema}.")
