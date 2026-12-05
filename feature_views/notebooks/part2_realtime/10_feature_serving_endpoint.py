# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Part 2 · 10 · Feature Serving: one customer's live risk profile
# MAGIC The scorer returns a probability and a decision. Fraud analysts and the console also need the
# MAGIC *why*: how active the customer has been in the last five minutes, how far a payment is from their
# MAGIC 30-day normal, whether they have confirmed fraud history. A **Feature Serving** endpoint over the
# MAGIC FeatureSpec `fraud_customer_features` returns those stored values for one `customer_id`, from the
# MAGIC same Feature Views the model uses, so nobody queries the online store directly.
# MAGIC
# MAGIC | Kind | Features | Refreshed |
# MAGIC |---|---|---|
# MAGIC | Batch | 90-day count and average, 30-day destination countries, 90-day fraud reports | daily |
# MAGIC | Streaming Rolling | 5-minute count, 10-minute amount | Real-Time Mode |
# MAGIC | Streaming Sawtooth | 30-day average, stddev and count | Real-Time Mode leading edge |
# MAGIC
# MAGIC Request: `{"dataframe_records": [{"customer_id": "cust_123"}]}`. A customer with no stored rows
# MAGIC returns HTTP 200 with all-null values; treat that as "no history".

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0" "databricks-sdk>=0.138.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc
import ro_query

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("feature_endpoint", "fraud-customer-features")
dbutils.widgets.text("query_sp_scope", "")   # secret scope with sp_client_id, sp_client_secret (bundle var query_sp_scope)
ENDPOINT = dbutils.widgets.get("feature_endpoint").strip()
SCOPE = dbutils.widgets.get("query_sp_scope").strip()
SPEC = f"{catalog}.{schema}.{fc.SPEC_CUSTOMER}"

import pandas as pd
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ServedEntityInput
from databricks.feature_engineering import FeatureEngineeringClient
w = WorkspaceClient()
fe = FeatureEngineeringClient()

# COMMAND ----------
# MAGIC %md ## FeatureSpec over the stored features

# COMMAND ----------
try:
    fe.create_feature_spec(name=SPEC, features=[fe.get_feature(full_name=f"{catalog}.{schema}.{n}")
                                                for n in fc.CUSTOMER_PROFILE])
    print(f"Created FeatureSpec {SPEC} with {len(fc.CUSTOMER_PROFILE)} features")
except Exception as e:
    if not ("already" in str(e).lower() and "exist" in str(e).lower()):
        raise
    print(f"FeatureSpec {SPEC} already exists; reusing it")

# COMMAND ----------
# MAGIC %md ## Route-optimized Feature Serving endpoint
# MAGIC Created with the SDK, not `fe.create_feature_serving_endpoint`, which cannot set route optimization.
# MAGIC The served entity is the FeatureSpec's full name with no version; scale to zero keeps it free when idle.

# COMMAND ----------
fc.wait_online_tables(spark, fe, catalog, schema, fc.CUSTOMER_PROFILE, timeout_min=40)
served = ServedEntityInput(name="customer-features", entity_name=SPEC, workload_size="Small",
                           scale_to_zero_enabled=True)
ep = ro_query.create_or_update_route_optimized(w, ENDPOINT, served, tags={"project": "fraud-fv"})
ep = w.serving_endpoints.get(ENDPOINT)
assert ep.route_optimized, f"{ENDPOINT} created WITHOUT route optimization: delete and recreate"
assert all(e.scale_to_zero_enabled for e in ep.config.served_entities), f"{ENDPOINT}: scale-to-zero off"
print(f"{ENDPOINT}: route_optimized={ep.route_optimized} state={ep.state.ready}")

# COMMAND ----------
# MAGIC %md ## Grant the query service principal, then warm and read one profile

# COMMAND ----------
try:
    sp_id, sp_secret = dbutils.secrets.get(SCOPE, "sp_client_id"), dbutils.secrets.get(SCOPE, "sp_client_secret")
except Exception:
    sp_id = sp_secret = None
if sp_id:
    ro_query.grant_can_query(w, ENDPOINT, sp_id)
    customers = [r.customer_id for r in spark.sql(
        f"""SELECT customer_id FROM `{catalog}`.`{schema}`.{fc.LABELS} WHERE is_fraud = 1
            ORDER BY event_time DESC LIMIT 3""").collect()]
    client = ro_query.RouteOptimizedClient(ENDPOINT, sp_id, sp_secret, w)
    client.warm([{"customer_id": customers[0]}])
    out, ms = client.query([{"customer_id": c} for c in customers])
    display(pd.DataFrame(out.get("outputs", out)))
    print(f"{ENDPOINT}: {ms:.0f} ms for {len(customers)} customers (warm)")
else:
    print(f"Secret scope '{SCOPE}' not found: endpoint deployed, smoke test skipped.")
