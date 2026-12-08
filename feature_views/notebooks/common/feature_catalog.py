"""Single source of truth for the Lakeshore Bank payment fraud features, tables and models.

Notebooks import this with:
    import os, sys; sys.path.append(os.path.abspath("../common")); import feature_catalog as fc

Every name here matches BUILD_SPEC (catalog.schema objects, Feature Views, FeatureSpecs, models).
The small helpers at the bottom are shared by the training, validation and monitoring notebooks so
the point-in-time scoring path is written once.
"""
import re
import time

# ── entity and timestamps ────────────────────────────────────────────────────
ENTITY = "customer_id"
TS = "event_time"            # transactions + the stream payload (leaf name of value.event_time)
TS_REPORTS = "reported_at"   # fraud_reports
LABEL = "is_fraud"

# ── tables ───────────────────────────────────────────────────────────────────
CUSTOMERS = "customers"
ACCOUNTS = "accounts"
TRANSACTIONS = "transactions"
FRAUD_REPORTS = "fraud_reports"
LABELS = "labels"
HISTORY = "payment_events_history"     # Kafka-shaped history, StreamBackfillSource
INGEST = "payment_events_ingest"       # Stream ingestion destination (offline history)
STREAM = "payment_events_stream"       # registered Stream name
INFERENCE_LOG = "transaction_inference_log"
AUDIT_LOG = "mlops_audit_log"
DEPLOYED = "deployed_endpoints"

# Tags on what Feature Store and Model Serving create for us (materialization jobs and pipelines, endpoints). Some
# Databricks demo workspaces delete untagged jobs after 30 days; RemoveAfter keeps them. Elsewhere it is only a tag.
REMOVE_AFTER = "2027-06-01"


def tags(project):
    return {"project": project, "RemoveAfter": REMOVE_AFTER}

# ── Feature Views ────────────────────────────────────────────────────────────
# Batch (Part 1): DeltaTableSource, SlidingWindow, CronSchedule, offline + online.
BATCH_TXN = [
    "customer_txn_count_90d",
    "customer_avg_amount_90d",
    "customer_distinct_dest_countries_30d",
]
BATCH_REPORTS = ["customer_fraud_reports_90d"]
BATCH = BATCH_TXN + BATCH_REPORTS

# Streaming (Part 2): StreamSource on payment_events_stream, Real-Time Mode, online only.
ROLLING = ["customer_txn_count_5m", "customer_amount_sum_10m"]
SAWTOOTH = ["customer_avg_amount_30d", "customer_stddev_amount_30d", "customer_txn_count_30d"]
STREAMING = ROLLING + SAWTOOTH

# Request (RequestSource): arrive with the payment. Feature name equals the column name.
REQUEST_DOUBLE = ["amount"]
REQUEST_STRING = ["payment_type", "origin_country", "dest_country"]
REQUEST = REQUEST_DOUBLE + REQUEST_STRING

# CustomUDF (Part 2): computed at request time from stored + request features.
UDF = ["amount_deviation", "has_amount_history", "is_cross_border"]
UDF_FUNCTIONS = {  # feature name -> Unity Catalog Python function name (kept distinct on purpose)
    "amount_deviation": "udf_amount_deviation",
    "has_amount_history": "udf_has_amount_history",
    "is_cross_border": "udf_is_cross_border",
}

PART1 = BATCH + REQUEST
PART2 = BATCH + STREAMING + UDF + REQUEST
CUSTOMER_PROFILE = BATCH + STREAMING           # Feature Serving: stored features for one customer_id

NUMERIC_PART1 = BATCH + REQUEST_DOUBLE
NUMERIC_PART2 = BATCH + STREAMING + UDF + REQUEST_DOUBLE
CATEGORICAL = REQUEST_STRING

# Online/offline table prefixes. Plain single words: the streaming sink can fail on identifiers
# that force Postgres quoting.
PREFIX_OFFLINE = "fraudoff"
PREFIX_ONLINE = "fraudon"
PREFIX_STREAM = "fraudstream"
PREFIX_SAWTOOTH_OFFLINE = "fraudsawoff"

# ── FeatureSpecs, models, decisions ──────────────────────────────────────────
SPEC_PART1 = "fraud_scorer_features"
SPEC_PART2 = "fraud_realtime_features"
SPEC_CUSTOMER = "fraud_customer_features"
MODEL_PART1 = "fraud_scorer"
MODEL_PART2 = "fraud_scorer_realtime"
SERVED_ENTITY = "fraud-scorer"
DECISIONS = ("APPROVE", "STEP_UP", "DECLINE")
OUTPUT_COLUMNS = ("fraud_probability", "decision")

# Kafka event value fields (topic fins-payment-events, key = customer_id).
EVENT_FIELDS = ["txn_id", "customer_id", "account_id", "event_time", "amount", "payment_type",
                "merchant_category", "origin_country", "dest_country"]
PAYLOAD_JSON_SCHEMA = """{
  "type": "object",
  "properties": {
    "txn_id":            {"type": "string"},
    "customer_id":       {"type": "string"},
    "account_id":        {"type": "string"},
    "event_time":        {"type": "string", "format": "date-time"},
    "amount":            {"type": "number"},
    "payment_type":      {"type": "string"},
    "merchant_category": {"type": "string"},
    "origin_country":    {"type": "string"},
    "dest_country":      {"type": "string"}
  }
}"""


def model_features(include_streaming):
    """(lookup feature names, numeric columns) for the Part 1 or Part 2 scorer."""
    if include_streaming:
        return PART2, NUMERIC_PART2
    return PART1, NUMERIC_PART1


# ── widgets ──────────────────────────────────────────────────────────────────
def schema_from_widgets(dbutils, spark):
    """catalog/schema widgets. A blank schema derives fraud_<user> from current_user(), the same value
    the bundle's default fraud_${workspace.current_user.short_name} resolves to."""
    dbutils.widgets.text("catalog", "fins_industry_solutions")
    dbutils.widgets.text("schema", "")
    catalog = dbutils.widgets.get("catalog").strip()
    schema = dbutils.widgets.get("schema").strip()
    if not schema:
        user = spark.sql("SELECT current_user()").first()[0]
        schema = "fraud_" + re.sub(r"[^a-z0-9]+", "_", user.split("@")[0].lower()).strip("_")
    return catalog, schema


# ── Feature Engineering helpers ──────────────────────────────────────────────
def get_or_create_feature(fe, catalog, schema, name, **kwargs):
    """create_feature is not idempotent (AlreadyExists on re-run), so reuse an existing definition."""
    try:
        f = fe.get_feature(full_name=f"{catalog}.{schema}.{name}")
        print(f"reuse   {name}")
        return f
    except Exception:
        f = fe.create_feature(catalog_name=catalog, schema_name=schema, name=name, **kwargs)
        print(f"created {name}")
        return f


def materializations(w, catalog, schema, feature):
    """Every materialization of a feature with pipeline_id / job_id / streaming_mode filled in
    (the list response can omit them, the per-id GET does not)."""
    r = w.api_client.do("GET", "/api/2.0/feature-engineering/materialized-features",
                        query={"feature_name": f"{catalog}.{schema}.{feature}"})
    out = []
    for m in r.get("materialized_features", []):
        mid = m.get("materialized_feature_id")
        out.append(w.api_client.do("GET", f"/api/2.0/feature-engineering/materialized-features/{mid}")
                   if mid else m)
    return out


def wait_online_tables(spark, fe, catalog, schema, names, timeout_min=40, poll_s=30):
    """Block until every online table behind `names` is queryable and non-empty. Endpoints created
    before the first backfill lands go UPDATE_FAILED and need a delete and recreate."""
    tables = {}
    for n in names:
        for m in fe.list_materialized_features(feature_name=f"{catalog}.{schema}.{n}"):
            if m.is_online:
                t = m.table_name if m.table_name.count(".") >= 2 else f"{catalog}.{schema}.{m.table_name.split('.')[-1]}"
                tables.setdefault(t, []).append(n)
    missing = [n for n in names if not any(n in v for v in tables.values())]
    if missing:
        raise RuntimeError(f"features not materialized online: {missing}")
    pending, never_queryable = set(tables), set(tables)
    deadline = time.time() + timeout_min * 60
    while pending and time.time() < deadline:
        for t in list(pending):
            try:
                n = spark.sql(f"SELECT 1 FROM {t} LIMIT 1").count()
                never_queryable.discard(t)
                # Streaming online tables only hold keys with recent events (Rolling windows expire),
                # so an empty one is healthy: being queryable is enough.
                if n > 0 or t.split(".")[-1].startswith(PREFIX_STREAM):
                    pending.discard(t)
                    print(f"  ready: {t} <- {tables[t]}")
            except Exception:
                pass
        if pending:
            time.sleep(poll_s)
    if pending & never_queryable:
        raise TimeoutError(f"online tables never became queryable: {sorted(pending & never_queryable)}")
    if pending:
        print(f"WARNING: queryable but still empty after {timeout_min} min: {sorted(pending)}")
    return tables


def pipeline_state(w, pipeline_id):
    return str(w.pipelines.get(pipeline_id=pipeline_id).state).split(".")[-1]


def wait_pipelines_running(w, resolve, timeout_min=30, poll_s=20):
    """Poll until every pipeline exists and is RUNNING. `resolve()` returns (pipeline_ids, complete) and
    is re-run on every poll: Feature Engineering provisions RTM pipelines asynchronously (often 10+
    minutes after materialize_features) and re-materializing changes the ids. `complete` is False while
    some pipeline has not been provisioned yet. IDLE pipelines are started once."""
    deadline = time.time() + timeout_min * 60
    started = set()
    while True:
        found, complete = resolve()
        ids = sorted(found)
        states = {p: pipeline_state(w, p) for p in ids}
        failed = [p for p, s in states.items() if s == "FAILED"]
        if failed:
            raise RuntimeError(f"pipelines FAILED: {failed}; open them to read the event log")
        for p, s in states.items():
            if s == "IDLE" and p not in started:
                w.pipelines.start_update(pipeline_id=p)
                started.add(p)
                print(f"  started IDLE pipeline {p}")
        if complete and ids and all(s == "RUNNING" for s in states.values()):
            print(f"  {len(ids)} pipelines RUNNING")
            return ids
        if time.time() > deadline:
            raise TimeoutError(f"pipelines not RUNNING after {timeout_min} min: {states} (all provisioned: {complete})")
        print(f"  waiting: {states or 'no pipelines provisioned yet'}")
        time.sleep(poll_s)


# ── point-in-time scoring path (training, validation smoke test, monitoring) ──
def label_frame(spark, catalog, schema, where=None):
    """Labels ready for create_training_set.

    The lookup time is moved 1 ms before the payment so features never include the payment being
    scored: online, the app scores a payment before it reaches Kafka. `reported_at` is the
    timeseries key of the fraud_reports feature, so it carries the same lookup time.
    """
    from pyspark.sql import functions as F
    df = spark.table(f"`{catalog}`.`{schema}`.{LABELS}")
    if where:
        df = df.where(where)
    return (df.withColumn("payment_time", F.col(TS))
              .withColumn(TS, F.col(TS) - F.expr("INTERVAL 1 MILLISECOND"))
              .withColumn(TS_REPORTS, F.col(TS)))


def prepare_matrix(pdf, numeric, categorical=CATEGORICAL):
    """Same coercion the model saw in training: numerics to float, categoricals to str."""
    import pandas as pd
    for c in numeric:
        pdf[c] = pd.to_numeric(pdf[c], errors="coerce").astype(float)
    for c in categorical:
        pdf[c] = pdf[c].astype(str)
    return pdf


def score_with_features(fe, spark, catalog, schema, raw_model_uri, include_streaming, labels_df):
    """Score labeled payments through the same point-in-time feature path as training.

    fe.score_batch does not support models with streaming features, so both scorers are scored
    the same way: Feature Views compute every feature as of the payment, and the plain sklearn
    artifact logged next to the Feature Engineering model returns fraud_probability + decision.
    """
    import mlflow
    names, numeric = model_features(include_streaming)
    features = [fe.get_feature(full_name=f"{catalog}.{schema}.{n}") for n in names]
    ts = fe.create_training_set(df=labels_df, features=features, label=LABEL)
    pdf = prepare_matrix(ts.load_df().toPandas(), numeric)
    model = mlflow.sklearn.load_model(raw_model_uri)
    out = model.predict(pdf[numeric + CATEGORICAL])
    pdf["fraud_probability"] = out["fraud_probability"].to_numpy()
    pdf["decision"] = out["decision"].to_numpy()
    return pdf, numeric
