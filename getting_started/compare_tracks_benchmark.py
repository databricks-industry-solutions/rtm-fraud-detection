# Databricks notebook source
# MAGIC %md
# MAGIC # Optional: compare the two tracks' freshness on the same payments
# MAGIC
# MAGIC For SAs benchmarking both architectures. Deploy **both** tracks on the **same Kafka topic** (same `kafka_topic`,
# MAGIC `kafka_connection`, catalog and schema), warm both up, and send traffic from either console. This notebook then
# MAGIC reads each track's own commit timestamps from Lakebase and reports them side by side:
# MAGIC
# MAGIC | Track | Measured | Source |
# MAGIC |---|---|---|
# MAGIC | DIY | event → decision committed (every payment) | `rtm_diy.decisions`: `commit_ts − event_ts` |
# MAGIC | Feature Views | event → feature committed (latest event per customer) | streaming online table of `customer_txn_count_5m`: `commit_time − event_time` |
# MAGIC
# MAGIC The two measure different things: DIY lands a **decision** (state + rules + model in-stream), Feature Views lands an
# MAGIC **updated feature** that the scorer reads on the next request. Each track's README has its full latency breakdown.
# MAGIC Runs on serverless or classic compute.

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]" "databricks-sdk>=0.70"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalog", "fins_industry_solutions")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("diy_lakebase_project", "rtm-fraud")
dbutils.widgets.text("fv_online_store", "rtmfraudfv")
dbutils.widgets.text("window_minutes", "10")

import re

import pandas as pd
import psycopg
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
user = w.current_user.me().user_name
catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip() or "rtm_fraud_" + re.sub(r"[^a-z0-9]+", "_", user.split("@")[0].lower())
window = int(dbutils.widgets.get("window_minutes"))


def pg(project: str, database: str):
    ep = f"projects/{project}/branches/production/endpoints/primary"
    host = w.postgres.get_endpoint(name=ep).status.hosts.host
    token = w.postgres.generate_database_credential(endpoint=ep).token
    return psycopg.connect(host=host, dbname=database, user=user, password=token, sslmode="require")


PCT = "percentile_cont(ARRAY[0.5, 0.9, 0.99]) WITHIN GROUP (ORDER BY {expr})"

# COMMAND ----------

# MAGIC %md ## DIY: event → decision committed in Lakebase

# COMMAND ----------

with pg(dbutils.widgets.get("diy_lakebase_project"), "databricks_postgres") as c:
    n, diy = c.execute(f"""
        SELECT count(*), {PCT.format(expr="extract(epoch FROM commit_ts - event_ts) * 1000")}
        FROM rtm_diy.decisions
        WHERE event_ts > now() - make_interval(mins => %s) AND commit_ts >= event_ts""", (window,)).fetchone()
print(f"DIY: {n:,} decisions in the last {window} min")

# COMMAND ----------

# MAGIC %md ## Feature Views: event → feature committed in the online store

# COMMAND ----------

feature = f"{catalog}.{schema}.customer_txn_count_5m"
mats = w.api_client.do("GET", "/api/2.0/feature-engineering/materialized-features", query={"feature_name": feature})
online = [m for m in mats.get("materialized_features", []) if m.get("streaming_mode") and m.get("table_name")]
if not online:
    raise RuntimeError(f"No streaming online materialization for {feature}: deploy and run the Feature Views track first.")
table = online[0]["table_name"].split(".")[-1]
with pg(dbutils.widgets.get("fv_online_store"), catalog) as c:
    m, fv = c.execute(f"""
        SELECT count(*), {PCT.format(expr="extract(epoch FROM commit_time - event_time) * 1000")}
        FROM "{schema}"."{table}"
        WHERE event_time > now() - make_interval(mins => %s) AND commit_time >= event_time""", (window,)).fetchone()
print(f"Feature Views: {m:,} customer keys updated in the last {window} min ({table})")

# COMMAND ----------

# MAGIC %md ## Side by side

# COMMAND ----------

row = lambda name, what, k, p: {"track": name, "measures": what, "n": k,
                                 **({f"p{q}_ms": round(v, 1) for q, v in zip((50, 90, 99), p)} if p else {})}
display(pd.DataFrame([
    row("DIY", "event -> decision committed (per payment)", n, diy),
    row("Feature Views", "event -> feature committed (latest event per customer)", m, fv),
]))
