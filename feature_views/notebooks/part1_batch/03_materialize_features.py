# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 · Materialize the batch Feature Views
# MAGIC Databricks provisions serverless pipelines that keep the features fresh in two places:
# MAGIC **offline** Delta tables (history) and the **online** Lakebase store `fraudfv` (millisecond lookups
# MAGIC at scoring time). Nothing to schedule or write by hand.
# MAGIC
# MAGIC - Aggregations use a daily `CronSchedule`; the first backfill starts immediately.
# MAGIC - Offline and online destinations use different table prefixes (`fraudoff`, `fraudon`).
# MAGIC - One `materialize_features` call per source table.
# MAGIC - Re-runs skip features that are already materialized into this store.
# MAGIC
# MAGIC The notebook blocks until every online table has its first backfill, so the scoring endpoint
# MAGIC (notebook 06) never starts against a missing table.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys, time
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("online_store_name", "fraudfv")
osn = dbutils.widgets.get("online_store_name").strip()

from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities import OfflineStoreConfig, OnlineStoreConfig, CronSchedule
fe = FeatureEngineeringClient()


def gf(name):
    return fe.get_feature(full_name=f"{catalog}.{schema}.{name}")


def materialized_here(name):
    """Re-run guard: only a materialization into THIS online store counts."""
    ms = list(fe.list_materialized_features(feature_name=f"{catalog}.{schema}.{name}"))
    return any(m.is_online and getattr(getattr(m, "online_store_config", None), "online_store_name", None) == osn
               for m in ms)

# COMMAND ----------
# MAGIC %md ## Wait for the online store

# COMMAND ----------
deadline = time.time() + 30 * 60
while True:
    try:
        state = str(getattr(fe.get_online_store(name=osn), "state", "")).upper().split(".")[-1]
    except Exception:
        state = "NOT_FOUND"
    if state == "AVAILABLE":
        print(f"online store {osn}: AVAILABLE")
        break
    if "FAIL" in state:
        raise RuntimeError(f"online store {osn} is {state}")
    if time.time() > deadline:
        raise TimeoutError(f"online store {osn} not AVAILABLE after 30 min (state={state})")
    print(f"online store {osn}: {state}; waiting")
    time.sleep(30)

# COMMAND ----------
# MAGIC %md ## Offline + online, daily, one call per source

# COMMAND ----------
# >>> how:materialize
offline = OfflineStoreConfig(catalog_name=catalog, schema_name=schema, table_name_prefix="fraudoff")
online = OnlineStoreConfig(catalog_name=catalog, schema_name=schema, table_name_prefix="fraudon",
                           online_store_name=osn)
daily = CronSchedule(quartz_cron_expression="0 0 2 * * ?", timezone_id="UTC")

for source, names in {"transactions": fc.BATCH_TXN, "fraud_reports": fc.BATCH_REPORTS}.items():
    todo = [n for n in names if not materialized_here(n)]
    if not todo:
        print(f"{source:<14} already materialized in '{osn}'")
        continue
    fe.materialize_features(
        features=[gf(n) for n in todo],
        offline_config=offline,
        online_config=online,
        trigger=daily,                     # first backfill runs now, then every day at 02:00 UTC
        tags={"project": "fraud-fv"},
    )
    print(f"{source:<14} materialized {todo}")
# <<< how:materialize

# COMMAND ----------
# MAGIC %md ## Block until every online table has its first backfill

# COMMAND ----------
tables = fc.wait_online_tables(spark, fe, catalog, schema, fc.BATCH, timeout_min=40)
print(f"{len(tables)} online tables serve {len(fc.BATCH)} batch features from store '{osn}'.")
