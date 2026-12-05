# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Lakeshore Bank scores every customer payment in real time and decides **APPROVE**, **STEP_UP**
# MAGIC (extra verification) or **DECLINE**. This notebook prepares the place everything lives:
# MAGIC
# MAGIC - a per-user schema, `fraud_<user>` by default (override with the `schema` widget);
# MAGIC - one Lakebase online store, `fraudfv`, that serves every batch and streaming feature.
# MAGIC
# MAGIC **Prerequisites:** a Unity Catalog catalog on **standard storage** (streaming Feature Views do not
# MAGIC support default storage) on which you hold `USE CATALOG` and `CREATE SCHEMA`. The notebook assumes the
# MAGIC catalog exists; set `create_catalog=true` only if you hold `CREATE CATALOG`.
# MAGIC
# MAGIC **One store for everything.** A served model cannot look up features across several online
# MAGIC stores, and splitting them breaks route-optimized serving. Part 2 checks this before it materializes.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys, time
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("online_store_name", "fraudfv")
dbutils.widgets.dropdown("create_catalog", "false", ["false", "true"])
online_store_name = dbutils.widgets.get("online_store_name").strip()
create_catalog = dbutils.widgets.get("create_catalog") == "true"
print(f"catalog={catalog} schema={schema} online_store={online_store_name}")

# COMMAND ----------
# MAGIC %md ## Catalog and schema

# COMMAND ----------
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()

if any(c.name == catalog for c in w.catalogs.list()):
    print(f"Catalog {catalog} exists; reusing it.")
elif not create_catalog:
    raise RuntimeError(
        f"Catalog {catalog!r} does not exist. Ask a metastore admin to create it on STANDARD storage and "
        "grant you USE CATALOG + CREATE SCHEMA, or set create_catalog=true if you hold CREATE CATALOG.")
else:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")
    print(f"Created catalog {catalog}.")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
print(f"Schema {catalog}.{schema} ready.")

# COMMAND ----------
# MAGIC %md ## Lakebase online store
# MAGIC The name must be DNS-compliant: lowercase letters and digits, no underscores. Creation is
# MAGIC idempotent; notebook 03 waits for the store to become AVAILABLE before materializing.

# COMMAND ----------
from databricks.feature_engineering import FeatureEngineeringClient
fe = FeatureEngineeringClient()

try:
    store = fe.get_online_store(name=online_store_name)
except Exception:
    store = None
if store is not None:
    print(f"Online store {online_store_name} exists (state={getattr(store, 'state', '?')}).")
else:
    try:
        fe.create_online_store(name=online_store_name, capacity="CU_1")
        print(f"Created online store {online_store_name} (CU_1).")
    except Exception as e:
        if not ("already" in str(e).lower() and "exist" in str(e).lower()):
            raise
        print(f"Online store {online_store_name} already exists.")
    # create_online_store can return None: re-fetch to confirm it is registered.
    for _ in range(10):
        try:
            store = fe.get_online_store(name=online_store_name)
            break
        except Exception:
            time.sleep(15)
    print(f"Online store {online_store_name}: state={getattr(store, 'state', 'pending')}")
