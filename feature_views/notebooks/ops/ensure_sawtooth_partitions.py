# Databricks notebook source
# MAGIC %md
# MAGIC # Guard: keep the Sawtooth online tables' day partitions ahead
# MAGIC
# MAGIC A Sawtooth online table in the Lakebase online store is partitioned by day (`<table>_pYYYYMMDD`). Feature
# MAGIC Store's nightly batch job adds the next days, but it fails while the online store is disabled, and the
# MAGIC console's auto-off disables it between demos. With no partition for today, the Real-Time Mode pipeline cannot
# MAGIC write the 30-day features.
# MAGIC
# MAGIC The console's Warm up starts this job (`fv_sawtooth_partitions`); it can also be run by hand. It:
# MAGIC 1. enables the online store if it is disabled, and disables it again at the end;
# MAGIC 2. adds every missing daily partition from yesterday through `days_ahead` days ahead, for each table split
# MAGIC    into daily partitions;
# MAGIC 3. copies the newest partition's grants (the app and endpoint readers) onto each new one.
# MAGIC
# MAGIC It runs as the job owner, who must own the online tables (the identity that materialized the features).

# COMMAND ----------
# MAGIC %pip install "psycopg[binary]>=3.2" "databricks-sdk>=0.138.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import datetime as dt
import os
import sys
import time

sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc
import partitions as pt
import psycopg
from databricks.sdk import WorkspaceClient

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("online_store_name", "rtmfraudfv")
dbutils.widgets.text("days_ahead", "8")
osn = dbutils.widgets.get("online_store_name").strip()
days_ahead = int(dbutils.widgets.get("days_ahead"))
w = WorkspaceClient()
endpoint = f"projects/{osn}/branches/production/endpoints/primary"
print(f"online store {osn} · database {catalog} · schema {schema} · {days_ahead} days ahead")

# COMMAND ----------
# MAGIC %md ## 1 · Make sure the online store accepts connections

# COMMAND ----------
def disabled() -> bool:
    return bool((w.api_client.do("GET", f"/api/2.0/postgres/{endpoint}").get("status") or {}).get("disabled"))


def enable():
    w.api_client.do("PATCH", f"/api/2.0/postgres/{endpoint}", query={"update_mask": "spec.disabled"},
                    body={"spec": {"disabled": False}})


was_disabled = disabled()
conn = None
deadline = time.time() + 5 * 60
while conn is None:
    # The console, while paused, disables an enabled-but-idle store within a minute: re-enable and connect at once
    # (a live connection keeps the compute active).
    if disabled():
        enable()
    try:
        host = w.postgres.get_endpoint(name=endpoint).status.hosts.host
        token = w.postgres.generate_database_credential(endpoint=endpoint).token
        conn = psycopg.connect(host=host, dbname=catalog, user=w.current_user.me().user_name, password=token,
                               sslmode="require", autocommit=True, connect_timeout=20)
    except Exception as e:  # noqa: BLE001
        if time.time() > deadline:
            raise RuntimeError(f"online store {osn} did not accept a connection: {str(e)[:200]}") from e
        time.sleep(5)
print(f"connected (store was {'disabled' if was_disabled else 'enabled'})")

# COMMAND ----------
# MAGIC %md ## 2 · Add the missing day partitions, with the newest partition's grants

# COMMAND ----------
today = dt.datetime.now(dt.timezone.utc).date()
grants_q = ("select grantee, privilege_type from information_schema.role_table_grants "
            "where table_schema = %s and table_name = %s")
added = []
try:
    parents = [r[0] for r in conn.execute(
        "select c.relname from pg_class c join pg_namespace n on n.oid = c.relnamespace "
        "where n.nspname = %s and c.relkind = 'p' order by 1", (schema,)).fetchall()]
    for parent in parents:
        children = [r[0] for r in conn.execute(
            "select c.relname from pg_inherits i join pg_class c on c.oid = i.inhrelid "
            "join pg_class p on p.oid = i.inhparent join pg_namespace n on n.oid = p.relnamespace "
            "where n.nspname = %s and p.relname = %s", (schema, parent)).fetchall()]
        if not pt.is_daily(parent, children):
            continue
        template = pt.latest_child(parent, children)
        grants = conn.execute(grants_q, (schema, template)).fetchall() if template else []
        for day in pt.missing_days(parent, children, today, days_ahead):
            conn.execute(pt.create_sql(schema, parent, day))
            child = pt.partition_name(parent, day)
            for grantee, privilege in grants:
                conn.execute(f'GRANT {privilege} ON "{schema}"."{child}" TO "{grantee}"')
            added.append(child)
        print(f"{parent}: daily partitions through {today + dt.timedelta(days=days_ahead)}"
              f" ({len(grants)} grants copied from {template})")
finally:
    conn.close()
print(f"added {len(added)} partition(s): {', '.join(added) or 'none needed'}")

# COMMAND ----------
# MAGIC %md ## 3 · Leave the online store as it was

# COMMAND ----------
if was_disabled:
    w.api_client.do("PATCH", f"/api/2.0/postgres/{endpoint}", query={"update_mask": "spec.disabled"},
                    body={"spec": {"disabled": True}})
    print("online store disabled again, as it was")
