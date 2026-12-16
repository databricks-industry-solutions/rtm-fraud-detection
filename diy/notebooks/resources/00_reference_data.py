# Databricks notebook source
# MAGIC %md
# MAGIC # Reference data (`%run ./resources/00_reference_data`, after `00_config`)
# MAGIC
# MAGIC `customers` is the reference table used to enrich every payment: home country, segment and tenure.
# MAGIC Its DDL and deterministic generation match the Feature Views track (`feature_views/notebooks/part1_batch/01_generate_data`).
# MAGIC That keeps customer IDs (`cust_<n>`) and attributes identical whether the DIY track runs alone or next to
# MAGIC the Feature Views track. If that track already created the table, it is reused as is.

# COMMAND ----------

N_CUSTOMERS = 100_000  # country lists (HOME, TRAVEL, FAMILY, ONLINE_ABROAD, HIGH_RISK) come from rtm_fraud_core


def _u(salt: str, key: str = "CAST(id AS STRING)") -> str:
    """Deterministic uniform in [0, 1) (same hashing as the Feature Views track's data generator)."""
    return f"CAST(pmod(xxhash64({key}, '{salt}'), 1000000000) / 1000000000.0 AS DOUBLE)"


CUSTOMERS = f"`{catalog}`.`{schema}`.customers"
spark.sql(f"""CREATE TABLE IF NOT EXISTS {CUSTOMERS} (customer_id STRING, home_country STRING, segment STRING,
              tenure_months INT, created_at TIMESTAMP) TBLPROPERTIES (delta.enableChangeDataFeed = true)""")

if spark.table(CUSTOMERS).limit(1).count() == 0:
    home_case = (f"CASE WHEN {_u('c_home')} < .70 THEN 'US' WHEN {_u('c_home')} < .78 THEN 'GB' "
                 f"WHEN {_u('c_home')} < .85 THEN 'CA' WHEN {_u('c_home')} < .90 THEN 'MX' "
                 f"WHEN {_u('c_home')} < .94 THEN 'DE' WHEN {_u('c_home')} < .97 THEN 'FR' ELSE 'IN' END")
    spark.sql(f"""
    INSERT INTO {CUSTOMERS}
    SELECT concat('cust_', id) AS customer_id,
           {home_case} AS home_country,
           CASE WHEN {_u('c_seg')} < .70 THEN 'retail' WHEN {_u('c_seg')} < .82 THEN 'premier'
                WHEN {_u('c_seg')} < .92 THEN 'small_business' ELSE 'student' END AS segment,
           CAST(1 + {_u('c_ten')} * 239 AS INT) AS tenure_months,
           current_timestamp() - make_interval(0, CAST(1 + {_u('c_ten')} * 239 AS INT)) AS created_at
    FROM range(0, {N_CUSTOMERS}) AS t(id)
    """)
    print(f"Created {CUSTOMERS} ({N_CUSTOMERS:,} customers).")
else:
    print(f"Reusing existing {CUSTOMERS} ({spark.table(CUSTOMERS).count():,} customers).")

# COMMAND ----------

# Customer pool for the console's payment generator, so the console needs no SQL warehouse to load it
# (customer_id, home_country, account_id; one JSON object per line).
import os

spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.artifacts")
CONSOLE_CUSTOMERS_FILE = f"/Volumes/{catalog}/{schema}/artifacts/console_customers.json"
if not os.path.exists(CONSOLE_CUSTOMERS_FILE):
    _acct = spark.catalog.tableExists(f"{catalog}.{schema}.accounts")
    _pool = spark.sql(f"""
        SELECT c.customer_id, c.home_country, {'max_by(a.account_id, a.opened_at)' if _acct else 'CAST(NULL AS STRING)'} AS account_id
        FROM `{catalog}`.`{schema}`.customers c
        {f'LEFT JOIN `{catalog}`.`{schema}`.accounts a ON a.customer_id = c.customer_id' if _acct else ''}
        GROUP BY c.customer_id, c.home_country ORDER BY xxhash64(c.customer_id) LIMIT 100000""").toPandas()
    _pool.to_json(CONSOLE_CUSTOMERS_FILE, orient="records", lines=True)
    print(f"Wrote {len(_pool):,} customers to {CONSOLE_CUSTOMERS_FILE} for the console.")

# Broadcast-sized lookup for stream-static joins. Real-Time Mode supports only broadcast stream-static joins.
customers_ref = F.broadcast(spark.table(CUSTOMERS).select("customer_id", "home_country", "segment", "tenure_months"))
