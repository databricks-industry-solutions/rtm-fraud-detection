# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 · Deploy the route-optimized scorer
# MAGIC The `@Champion` scorer goes behind a **route-optimized** Model Serving endpoint, `fraud-scorer-online`.
# MAGIC The bank's payment service sends only the customer and the payment:
# MAGIC
# MAGIC `{"dataframe_records": [{"customer_id", "amount", "payment_type", "origin_country", "dest_country"}]}`
# MAGIC
# MAGIC The endpoint looks up the customer's features in the online store by `customer_id` and returns
# MAGIC `fraud_probability` and `decision`. No feature code runs in the caller.
# MAGIC
# MAGIC - `route_optimized=True` is a creation-time property, so it is asserted after every deploy.
# MAGIC - Scale to zero keeps an idle demo free; the first request after idling is a cold start (~40 s),
# MAGIC   so the smoke test warms the endpoint first.
# MAGIC - Route-optimized endpoints accept only an OAuth token for a service principal with `CAN_QUERY`.
# MAGIC   Its credentials live in the secret scope `query_sp_scope` (`sp_client_id`, `sp_client_secret`).
# MAGIC
# MAGIC The FeatureSpec `fraud_scorer_features` records the same feature contract as a governed Unity
# MAGIC Catalog object. Part 3 re-runs this notebook to redeploy a retrained Champion.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0" "databricks-sdk>=0.138.0" "mlflow>=3,<4"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc
import ro_query

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("model_name", fc.MODEL_PART1)
dbutils.widgets.text("model_endpoint", "fraud-scorer-online")
dbutils.widgets.text("feature_spec_name", fc.SPEC_PART1)
dbutils.widgets.text("query_sp_scope", "")   # secret scope with sp_client_id, sp_client_secret (bundle var query_sp_scope)
dbutils.widgets.dropdown("include_streaming", "false", ["false", "true"])
MODEL = f"{catalog}.{schema}.{dbutils.widgets.get('model_name').strip()}"
MODEL_EP = dbutils.widgets.get("model_endpoint").strip()
SPEC = f"{catalog}.{schema}.{dbutils.widgets.get('feature_spec_name').strip()}"
SCOPE = dbutils.widgets.get("query_sp_scope").strip()
STREAMING = dbutils.widgets.get("include_streaming") == "true"

import pandas as pd
from mlflow.tracking import MlflowClient
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import ResourceAlreadyExists
from databricks.sdk.service.serving import EndpointCoreConfigInput, EndpointTag, ServedEntityInput
from databricks.feature_engineering import FeatureEngineeringClient

w = WorkspaceClient()
fe = FeatureEngineeringClient()
client = MlflowClient(registry_uri="databricks-uc")
champion = client.get_model_version_by_alias(MODEL, "Champion")
print(f"Deploying {MODEL} v{champion.version} (@Champion) to {MODEL_EP}")

# COMMAND ----------
# MAGIC %md ## FeatureSpec: the feature contract as a governed object

# COMMAND ----------
names, _ = fc.model_features(STREAMING)
try:
    fe.create_feature_spec(name=SPEC, features=[fe.get_feature(full_name=f"{catalog}.{schema}.{n}") for n in names])
    print(f"Created FeatureSpec {SPEC} with {len(names)} features")
except Exception as e:
    if not ("already" in str(e).lower() and "exist" in str(e).lower()):
        raise
    print(f"FeatureSpec {SPEC} already exists; reusing it")

# COMMAND ----------
# MAGIC %md ## Route-optimized scorer endpoint (get-or-create, then assert)

# COMMAND ----------
# >>> how:endpoints
served = ServedEntityInput(name="fraud-scorer", entity_name=MODEL, entity_version=champion.version,
                           workload_size="Small", scale_to_zero_enabled=True)

if MODEL_EP not in {e.name for e in w.serving_endpoints.list()}:
    try:
        w.serving_endpoints.create(
            name=MODEL_EP,
            route_optimized=True,            # creation-time only: cannot be switched on later
            config=EndpointCoreConfigInput(name=MODEL_EP, served_entities=[served]),
            tags=[EndpointTag(key=k, value=v) for k, v in fc.tags("fraud-fv").items()],
        )
    except ResourceAlreadyExists:
        pass                                 # created concurrently: rolled below like any existing one

# New or existing: refuse a non-optimized endpoint, roll to a new Champion version if needed, wait for READY.
ro_query.create_or_update_route_optimized(w, MODEL_EP, served, tags=fc.tags("fraud-fv"))
ep = w.serving_endpoints.get(MODEL_EP)
assert ep.route_optimized, f"{MODEL_EP} created WITHOUT route optimization: delete and recreate"
assert all(e.scale_to_zero_enabled for e in ep.config.served_entities), f"{MODEL_EP}: scale-to-zero off"
print(f"{MODEL_EP}: route_optimized={ep.route_optimized} state={ep.state.ready} v{champion.version}")
# <<< how:endpoints

# COMMAND ----------
# MAGIC %md ## Record what is deployed (read by the app and the dashboard)

# COMMAND ----------
t_step, t_decline = float(champion.tags["t_step_up"]), float(champion.tags["t_decline"])
spark.sql(f"""CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.{fc.DEPLOYED}
              (endpoint STRING, model STRING, version STRING, include_streaming BOOLEAN, feature_spec STRING,
               t_step_up DOUBLE, t_decline DOUBLE, deployed_at TIMESTAMP)""")
spark.sql(f"""MERGE INTO `{catalog}`.`{schema}`.{fc.DEPLOYED} t
              USING (SELECT '{MODEL_EP}' endpoint, '{MODEL}' model, '{champion.version}' version,
                            {str(STREAMING).lower()} include_streaming, '{SPEC}' feature_spec,
                            CAST({t_step} AS DOUBLE) t_step_up, CAST({t_decline} AS DOUBLE) t_decline,
                            current_timestamp() deployed_at) s
              ON t.endpoint = s.endpoint
              WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------
# MAGIC %md ## Grant the query service principal

# COMMAND ----------
try:
    sp_id, sp_secret = dbutils.secrets.get(SCOPE, "sp_client_id"), dbutils.secrets.get(SCOPE, "sp_client_secret")
except Exception:
    sp_id = sp_secret = None
if sp_id:
    ro_query.grant_can_query(w, MODEL_EP, sp_id)       # permissions key on the endpoint id: re-grant every deploy
    print(f"Granted CAN_QUERY on {MODEL_EP} to the SP in scope '{SCOPE}'.")
else:
    print(f"Secret scope '{SCOPE}' not found: the endpoint is deployed, but querying needs a service principal.")

# COMMAND ----------
# MAGIC %md ## Smoke test: three payments
# MAGIC 1. A routine domestic card payment.
# MAGIC 2. A large wire to a country the customer has never paid (account-takeover shape).
# MAGIC 3. A domestic purchase far above the customer's usual amount.

# COMMAND ----------
cust = (spark.sql(f"""SELECT l.customer_id, c.home_country, avg(l.amount) AS usual
                      FROM `{catalog}`.`{schema}`.{fc.LABELS} l JOIN `{catalog}`.`{schema}`.{fc.CUSTOMERS} c
                      USING (customer_id) WHERE l.is_fraud = 0 GROUP BY 1, 2 HAVING count(*) >= 10
                      ORDER BY 1 LIMIT 1""").toPandas().iloc[0])
home = cust.home_country
records = [
    {"customer_id": cust.customer_id, "amount": round(float(cust.usual), 2), "payment_type": "card_present",
     "origin_country": home, "dest_country": home},
    {"customer_id": cust.customer_id, "amount": 12500.0, "payment_type": "wire",
     "origin_country": home, "dest_country": "NG"},
    {"customer_id": cust.customer_id, "amount": round(float(cust.usual) * 25, 2), "payment_type": "ecommerce",
     "origin_country": home, "dest_country": home},
]
if sp_id:
    scorer = ro_query.RouteOptimizedClient(MODEL_EP, sp_id, sp_secret, w)
    scorer.warm(records[:1])
    out, ms = scorer.query(records)
    result = pd.DataFrame(out["predictions"])
    result.insert(0, "case", ["routine card payment", "large wire to a new country", "amount spike"])
    display(result)
    assert set(result.decision) <= set(fc.DECISIONS), result
    print(f"{MODEL_EP}: {ms:.0f} ms for 3 payments (warm, from this driver)")
else:
    print("Skipped smoke test (no query service principal).")
