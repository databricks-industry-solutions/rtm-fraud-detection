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

# Broadcast-sized lookup for stream-static joins. Real-Time Mode supports only broadcast stream-static joins.
customers_ref = F.broadcast(spark.table(CUSTOMERS).select("customer_id", "home_country", "segment", "tenure_months"))
