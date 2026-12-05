# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Part 2 · 09 · Real-time scorer: batch + streaming + on-demand features
# MAGIC The Part 2 scorer (`fraud_scorer_realtime`, trained by notebook 04 with `include_streaming=true`)
# MAGIC goes behind the route-optimized endpoint `fraud-scorer-realtime`. The request is unchanged from Part 1:
# MAGIC
# MAGIC `{"dataframe_records": [{"customer_id", "amount", "payment_type", "origin_country", "dest_country"}]}`
# MAGIC
# MAGIC For each payment the endpoint looks up 4 batch and 5 streaming features in the one online store,
# MAGIC runs the 3 CustomUDF functions on the payment, and returns `fraud_probability` and `decision`.
# MAGIC A card-testing burst is visible to the model about a second after the payments reach Kafka.
# MAGIC
# MAGIC The FeatureSpec `fraud_realtime_features` publishes the exact feature contract of this model as a
# MAGIC governed Unity Catalog object: what is looked up, what is computed, what the caller sends.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0" "databricks-sdk>=0.138.0" "mlflow>=3,<4"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc
import ro_query

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("model_name", fc.MODEL_PART2)
dbutils.widgets.text("scorer_endpoint", "fraud-scorer-realtime")
dbutils.widgets.text("query_sp_scope", "")   # secret scope with sp_client_id, sp_client_secret (bundle var query_sp_scope)
MODEL = f"{catalog}.{schema}.{dbutils.widgets.get('model_name').strip()}"
ENDPOINT = dbutils.widgets.get("scorer_endpoint").strip()
SCOPE = dbutils.widgets.get("query_sp_scope").strip()
SPEC = f"{catalog}.{schema}.{fc.SPEC_PART2}"

import pandas as pd
from mlflow.tracking import MlflowClient
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ServedEntityInput
from databricks.feature_engineering import FeatureEngineeringClient

w = WorkspaceClient()
fe = FeatureEngineeringClient()
champion = MlflowClient(registry_uri="databricks-uc").get_model_version_by_alias(MODEL, "Champion")
assert champion.tags.get("include_streaming") == "true", f"{MODEL}@Champion was trained without streaming features"
print(f"Deploying {MODEL} v{champion.version} (@Champion) to {ENDPOINT}")

# COMMAND ----------
# MAGIC %md ## FeatureSpec: every feature the real-time scorer uses

# COMMAND ----------
# >>> how:feature_spec
def gf(name):
    return fe.get_feature(full_name=f"{catalog}.{schema}.{name}")

batch = [gf(n) for n in fc.BATCH]            # Lakebase lookups, refreshed daily
streaming = [gf(n) for n in fc.STREAMING]    # Lakebase lookups, refreshed in Real-Time Mode
on_demand = [gf(n) for n in fc.UDF]          # UC Python functions, run per request
request = [gf(n) for n in fc.REQUEST]        # sent by the caller with the payment

try:
    fe.create_feature_spec(name=SPEC, features=batch + streaming + on_demand + request)
    print(f"Created FeatureSpec {SPEC}")
except Exception as e:
    if not ("already" in str(e).lower() and "exist" in str(e).lower()):
        raise
    print(f"FeatureSpec {SPEC} already exists; reusing it")
# <<< how:feature_spec

# COMMAND ----------
# MAGIC %md ## Wait for the streaming online tables, then deploy
# MAGIC An endpoint created before its online tables exist goes `UPDATE_FAILED` and needs a recreate.

# COMMAND ----------
fc.wait_online_tables(spark, fe, catalog, schema, fc.BATCH + fc.STREAMING, timeout_min=40)

served = ServedEntityInput(name="fraud-scorer", entity_name=MODEL, entity_version=champion.version,
                           workload_size="Small", scale_to_zero_enabled=True)
ep = ro_query.create_or_update_route_optimized(w, ENDPOINT, served, tags={"project": "fraud-fv"})
ep = w.serving_endpoints.get(ENDPOINT)
assert ep.route_optimized, f"{ENDPOINT} created WITHOUT route optimization: delete and recreate"
print(f"{ENDPOINT}: route_optimized={ep.route_optimized} state={ep.state.ready}")

# COMMAND ----------
# MAGIC %md ## Record the deployment and grant the query service principal

# COMMAND ----------
t_step, t_decline = float(champion.tags["t_step_up"]), float(champion.tags["t_decline"])
spark.sql(f"""CREATE TABLE IF NOT EXISTS `{catalog}`.`{schema}`.{fc.DEPLOYED}
              (endpoint STRING, model STRING, version STRING, include_streaming BOOLEAN, feature_spec STRING,
               t_step_up DOUBLE, t_decline DOUBLE, deployed_at TIMESTAMP)""")
spark.sql(f"""MERGE INTO `{catalog}`.`{schema}`.{fc.DEPLOYED} t
              USING (SELECT '{ENDPOINT}' endpoint, '{MODEL}' model, '{champion.version}' version,
                            true include_streaming, '{SPEC}' feature_spec,
                            CAST({t_step} AS DOUBLE) t_step_up, CAST({t_decline} AS DOUBLE) t_decline,
                            current_timestamp() deployed_at) s
              ON t.endpoint = s.endpoint
              WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

try:
    sp_id, sp_secret = dbutils.secrets.get(SCOPE, "sp_client_id"), dbutils.secrets.get(SCOPE, "sp_client_secret")
except Exception:
    sp_id = sp_secret = None
if sp_id:
    ro_query.grant_can_query(w, ENDPOINT, sp_id)
    print(f"Granted CAN_QUERY on {ENDPOINT} to the SP in scope '{SCOPE}'.")
else:
    print(f"Secret scope '{SCOPE}' not found: querying needs a service principal.")

# COMMAND ----------
# MAGIC %md ## Smoke test: the same customer, three payments

# COMMAND ----------
cust = (spark.sql(f"""SELECT l.customer_id, c.home_country, avg(l.amount) AS usual
                      FROM `{catalog}`.`{schema}`.{fc.LABELS} l JOIN `{catalog}`.`{schema}`.{fc.CUSTOMERS} c
                      USING (customer_id) WHERE l.is_fraud = 0 GROUP BY 1, 2 HAVING count(*) >= 10
                      ORDER BY 1 LIMIT 1""").toPandas().iloc[0])
home = cust.home_country
records = [
    {"customer_id": cust.customer_id, "amount": round(float(cust.usual), 2), "payment_type": "card_present",
     "origin_country": home, "dest_country": home},
    {"customer_id": cust.customer_id, "amount": 2.49, "payment_type": "ecommerce",
     "origin_country": home, "dest_country": "NL"},
    {"customer_id": cust.customer_id, "amount": round(float(cust.usual) * 25, 2), "payment_type": "ecommerce",
     "origin_country": home, "dest_country": home},
]
if sp_id:
    scorer = ro_query.RouteOptimizedClient(ENDPOINT, sp_id, sp_secret, w)
    scorer.warm(records[:1])
    out, ms = scorer.query(records)
    result = pd.DataFrame(out["predictions"])
    result.insert(0, "case", ["routine card payment", "small foreign ecommerce", "amount spike"])
    display(result)
    assert set(result.decision) <= set(fc.DECISIONS), result
    print(f"{ENDPOINT}: {ms:.0f} ms for 3 payments (warm, from this driver)")
else:
    print("Skipped smoke test (no query service principal).")
