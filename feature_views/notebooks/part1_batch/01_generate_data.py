# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Generate Lakeshore Bank payments
# MAGIC Fully synthetic and reproducible: every random value is a hash of the row id, so the same
# MAGIC `anchor_date` produces the same data on any compute. History covers `history_days` (120) ending
# MAGIC at the anchor, 00:00 UTC today unless you pin it.
# MAGIC
# MAGIC | Table | Rows | Role |
# MAGIC |---|---:|---|
# MAGIC | `customers` | ~100k | home country, segment, tenure |
# MAGIC | `accounts` | ~230k | checking, savings, credit card |
# MAGIC | `transactions` | ~5M | every payment, `is_fraud` and the story-only `fraud_pattern` |
# MAGIC | `fraud_reports` | ~35k | confirmed fraud, reported 1 to 30 days after the payment |
# MAGIC | `labels` | last `label_days` of payments | point-in-time training rows |
# MAGIC | `payment_events_history` | ~5M | Kafka-shaped copy for the Stream backfill (Part 2) |
# MAGIC
# MAGIC **Fraud patterns (about 0.7% of payments):** `card_testing` (a burst of 5 to 20 small ecommerce
# MAGIC payments within 5 minutes), `account_takeover` (large cross-border wire or p2p transfer to a new
# MAGIC country), `amount_spike` (far above the customer's usual amount). **Legit look-alikes:** card
# MAGIC spend while travelling abroad, payday large purchases, recurring bills, family remittances.
# MAGIC
# MAGIC Money is DOUBLE everywhere: DECIMAL breaks Feature View aggregations, model signatures and
# MAGIC Feature Serving JSON. Re-runs keep existing data unless `overwrite=true`; tables are refreshed with
# MAGIC `INSERT OVERWRITE`, never `CREATE OR REPLACE`, so Change Data Feed on the Feature View sources survives.

# COMMAND ----------
import os, sys
from datetime import datetime, timezone, timedelta
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("anchor_date", "")          # YYYY-MM-DD; blank = today (UTC)
dbutils.widgets.text("history_days", "120")
dbutils.widgets.text("label_days", "30")
dbutils.widgets.dropdown("overwrite", "false", ["false", "true"])
ANCHOR_DATE = dbutils.widgets.get("anchor_date").strip()
HIST_DAYS = int(dbutils.widgets.get("history_days"))
LABEL_DAYS = int(dbutils.widgets.get("label_days"))
OVERWRITE = dbutils.widgets.get("overwrite") == "true"

spark.sql(f"USE `{catalog}`.`{schema}`")
if spark.catalog.tableExists(f"{catalog}.{schema}.{fc.TRANSACTIONS}") and not OVERWRITE:
    dbutils.notebook.exit(f"{catalog}.{schema}.transactions exists; keeping it (set overwrite=true to regenerate).")

anchor = (datetime.strptime(ANCHOR_DATE, "%Y-%m-%d").replace(tzinfo=timezone.utc) if ANCHOR_DATE
          else datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0))
DAY = 86_400_000
ANCHOR_MS = int(anchor.timestamp() * 1000)
HIST_MS = HIST_DAYS * DAY
START_MS = ANCHOR_MS - HIST_MS
print(f"history {anchor - timedelta(days=HIST_DAYS):%Y-%m-%d} -> {anchor:%Y-%m-%d} (UTC), labels = last {LABEL_DAYS} days")

# COMMAND ----------
# MAGIC %md ## Scale and deterministic randomness

# COMMAND ----------
N_CUSTOMERS = 100_000
N_RANDOM = 4_100_000      # everyday payments
N_CARD_TESTING = 2_000    # incidents (5 to 20 payments each)
N_TAKEOVER = 3_000        # incidents (1 to 3 transfers each)
N_SPIKE = 4_000           # single payments
COMPROMISED_EVERY = 6     # repeat-victim customers: id % 6 == 3, so fraud history carries signal

HOME = ["US", "GB", "CA", "MX", "DE", "FR", "IN"]
TRAVEL = ["ES", "IT", "JP", "FR", "GB", "MX", "CA", "PT", "TH", "GR"]
FAMILY = ["MX", "IN", "PH", "PL", "NG", "VN", "CO", "GB"]
ONLINE_ABROAD = ["GB", "IE", "NL", "CN", "US", "DE"]   # legit cross-border ecommerce AND card testing
HIGH_RISK = ["NG", "RO", "UA", "VN", "KH", "BR", "HK", "AE", "TR", "PH"]


def arr(xs):
    return "array(" + ",".join(f"'{x}'" for x in xs) + ")"


def pick(xs, uexpr):
    return f"element_at({arr(xs)}, CAST({uexpr} * {len(xs)} AS INT) + 1)"


def u(salt, key="CAST(id AS STRING)"):
    """Deterministic uniform in [0, 1). CAST AS DOUBLE matters: bigint / 1e9 is DECIMAL in Spark."""
    return f"CAST(pmod(xxhash64({key}, '{salt}'), 1000000000) / 1000000000.0 AS DOUBLE)"


def z(salt, key="CAST(id AS STRING)"):
    """Deterministic standard normal (Box-Muller over two hashed uniforms)."""
    return (f"(sqrt(-2.0 * ln(greatest({u(salt + '_a', key)}, 1e-9))) "
            f"* cos(2.0 * pi() * {u(salt + '_b', key)}))")


def victim(salt):
    return f"concat('cust_', CAST({u(salt)} * {N_CUSTOMERS // COMPROMISED_EVERY} AS INT) * {COMPROMISED_EVERY} + 3)"

# COMMAND ----------
# MAGIC %md ## Tables (explicit schemas, Change Data Feed on)

# COMMAND ----------
CDF = "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
spark.sql(f"""CREATE TABLE IF NOT EXISTS customers (customer_id STRING, home_country STRING, segment STRING,
              tenure_months INT, created_at TIMESTAMP) {CDF}""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS accounts (account_id STRING, customer_id STRING, product STRING,
              opened_at TIMESTAMP) {CDF}""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS transactions (txn_id STRING, customer_id STRING, account_id STRING,
              event_time TIMESTAMP, amount DOUBLE, payment_type STRING, merchant_category STRING,
              origin_country STRING, dest_country STRING, is_fraud INT, fraud_pattern STRING) {CDF}""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS fraud_reports (txn_id STRING, customer_id STRING,
              reported_at TIMESTAMP) {CDF}""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS labels (txn_id STRING, customer_id STRING, event_time TIMESTAMP,
              amount DOUBLE, payment_type STRING, origin_country STRING, dest_country STRING, is_fraud INT) {CDF}""")

# COMMAND ----------
# MAGIC %md ## Customers and accounts

# COMMAND ----------
home_case = (f"CASE WHEN {u('c_home')} < .70 THEN 'US' WHEN {u('c_home')} < .78 THEN 'GB' "
             f"WHEN {u('c_home')} < .85 THEN 'CA' WHEN {u('c_home')} < .90 THEN 'MX' "
             f"WHEN {u('c_home')} < .94 THEN 'DE' WHEN {u('c_home')} < .97 THEN 'FR' ELSE 'IN' END")
spark.sql(f"""
INSERT OVERWRITE customers
SELECT concat('cust_', id) AS customer_id,
       {home_case} AS home_country,
       CASE WHEN {u('c_seg')} < .70 THEN 'retail' WHEN {u('c_seg')} < .82 THEN 'premier'
            WHEN {u('c_seg')} < .92 THEN 'small_business' ELSE 'student' END AS segment,
       CAST(1 + {u('c_ten')} * 239 AS INT) AS tenure_months,
       timestamp_millis({ANCHOR_MS} - CAST((1 + {u('c_ten')} * 239) * 30.4 * {DAY} AS BIGINT)) AS created_at
FROM range(0, {N_CUSTOMERS}) AS t(id)
""")

CK = "customer_id"
spark.sql("CREATE OR REPLACE TEMP VIEW cust_n AS SELECT customer_id, substr(customer_id, 6) AS n, created_at FROM customers")
spark.sql(f"""
INSERT OVERWRITE accounts
SELECT concat('acct_', n, '_chk'), customer_id, 'checking', created_at FROM cust_n
UNION ALL
SELECT concat('acct_', n, '_sav'), customer_id, 'savings', created_at + INTERVAL 30 DAYS FROM cust_n
WHERE {u('a_sav', CK)} < 0.6
UNION ALL
SELECT concat('acct_', n, '_cc'), customer_id, 'credit_card', created_at + INTERVAL 60 DAYS FROM cust_n
WHERE {u('a_cc', CK)} < 0.7
""")

# Per-customer behavior that is not stored as a column: usual amount, travel window, family country.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW cust_profile AS
SELECT customer_id, home_country, substr(customer_id, 6) AS n,
       CAST(12 + pow({u('c_base', CK)}, 2) * 240 AS DOUBLE) AS base_amount,
       {u('a_cc', CK)} < 0.7 AS has_cc,
       {u('c_trav', CK)} < 0.12 AS traveler,
       {START_MS} + CAST({u('c_tstart', CK)} * ({HIST_MS} - 12 * {DAY}) AS BIGINT) AS travel_start_ms,
       CAST((4 + {u('c_tlen', CK)} * 8) * {DAY} AS BIGINT) AS travel_len_ms,
       CASE WHEN {pick(TRAVEL, u('c_tc', CK))} = home_country THEN 'ES' ELSE {pick(TRAVEL, u('c_tc', CK))} END AS travel_country,
       CASE WHEN {pick(FAMILY, u('c_fam', CK))} = home_country THEN 'PH' ELSE {pick(FAMILY, u('c_fam', CK))} END AS family_country
FROM customers
""")

# COMMAND ----------
# MAGIC %md ## Everyday payments, recurring bills and legit look-alikes

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW legit_random AS
WITH b AS (
  SELECT id,
         concat('cust_', CAST(pow({u('t_cust')}, 1.4) * {N_CUSTOMERS} AS INT)) AS customer_id,
         {START_MS} + CAST({u('t_ts')} * {HIST_MS} AS BIGINT) AS ts_ms,
         {u('t_type')} AS ut, {u('t_cat')} AS uc, {u('t_xb')} AS ux, {u('t_pay')} AS up, {z('t_amt')} AS zz
  FROM range(0, {N_RANDOM}) AS t(id)
), p AS (
  SELECT b.*, c.home_country, c.n, c.base_amount, c.has_cc, c.traveler, c.travel_start_ms, c.travel_len_ms,
         c.travel_country, c.family_country,
         CASE WHEN ut < .45 THEN 'card_present' WHEN ut < .75 THEN 'ecommerce' WHEN ut < .87 THEN 'p2p_transfer'
              WHEN ut < .97 THEN 'ach' ELSE 'wire' END AS payment_type
  FROM b JOIN cust_profile c USING (customer_id)
)
SELECT concat('txn_', id) AS txn_id, customer_id,
       CASE WHEN payment_type IN ('card_present', 'ecommerce') AND has_cc THEN concat('acct_', n, '_cc')
            ELSE concat('acct_', n, '_chk') END AS account_id,
       timestamp_millis(ts_ms) AS event_time,
       CAST(round(greatest(1.0, base_amount
         * CASE payment_type WHEN 'card_present' THEN 1.0 WHEN 'ecommerce' THEN 1.2 WHEN 'p2p_transfer' THEN 2.5
                             WHEN 'ach' THEN 4.0 ELSE 20.0 END
         * exp(0.6 * zz)
         * CASE WHEN dayofmonth(timestamp_millis(ts_ms)) IN (1, 15) AND up < .06
                     AND payment_type IN ('card_present', 'ecommerce') THEN 6.0 ELSE 1.0 END), 2) AS DOUBLE) AS amount,
       payment_type,
       CASE payment_type
         WHEN 'card_present' THEN {pick(['grocery', 'dining', 'fuel', 'retail', 'pharmacy', 'entertainment'], 'uc')}
         WHEN 'ecommerce' THEN {pick(['online_retail', 'subscriptions', 'travel', 'electronics', 'digital_goods'], 'uc')}
         WHEN 'p2p_transfer' THEN 'p2p'
         WHEN 'ach' THEN {pick(['utilities', 'insurance', 'loan_payment', 'brokerage'], 'uc')}
         ELSE 'wire_transfer' END AS merchant_category,
       home_country AS origin_country,
       CASE WHEN payment_type = 'card_present' AND traveler
                 AND ts_ms BETWEEN travel_start_ms AND travel_start_ms + travel_len_ms THEN travel_country
            WHEN payment_type = 'ecommerce' AND ux < .08 THEN {pick(ONLINE_ABROAD, 'ux / 0.08')}
            WHEN payment_type = 'p2p_transfer' AND ux < .04 THEN family_country
            WHEN payment_type = 'wire' AND ux < .30 THEN family_country
            ELSE home_country END AS dest_country,
       0 AS is_fraud, CAST(NULL AS STRING) AS fraud_pattern
FROM p
""")

BK = "concat(customer_id, '_', CAST(bill AS STRING))"                  # stable per bill
MK = "concat(customer_id, '_', CAST(bill AS STRING), '_', CAST(m AS STRING))"   # varies per month
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW legit_bills AS
WITH bills AS (
  SELECT c.*, bill FROM cust_profile c
  LATERAL VIEW explode(sequence(1, 1 + CAST({u('b_n', CK)} * 3 AS INT))) x AS bill
), occ AS (
  SELECT bills.*, m FROM bills LATERAL VIEW explode(sequence(0, {HIST_DAYS // 30})) y AS m
), t AS (
  SELECT *, {pick(['rent', 'utilities', 'insurance', 'phone', 'subscriptions'], u('b_cat', BK))} AS category,
         {START_MS} + CAST((m * 30 + 1 + {u('b_day', BK)} * 27) * {DAY} AS BIGINT)
           + CAST({u('b_hr', MK)} * 6 * 3600000 AS BIGINT) AS ts_ms
  FROM occ
)
SELECT concat('txn_b', n, '_', bill, '_', m) AS txn_id, customer_id, concat('acct_', n, '_chk') AS account_id,
       timestamp_millis(ts_ms) AS event_time,
       CAST(round(CASE category WHEN 'rent' THEN 600 + {u('b_amt', BK)} * 2000
                                WHEN 'utilities' THEN 40 + {u('b_amt', BK)} * 260
                                WHEN 'insurance' THEN 80 + {u('b_amt', BK)} * 320
                                WHEN 'phone' THEN 30 + {u('b_amt', BK)} * 90
                                ELSE 8 + {u('b_amt', BK)} * 22 END, 2) AS DOUBLE) AS amount,
       'ach' AS payment_type, category AS merchant_category, home_country AS origin_country,
       home_country AS dest_country, 0 AS is_fraud, CAST(NULL AS STRING) AS fraud_pattern
FROM t WHERE ts_ms < {ANCHOR_MS}
""")

# COMMAND ----------
# MAGIC %md ### Legit traffic that looks like fraud
# MAGIC Real banks see plenty of honest payments with the same surface as fraud: app-store and transit
# MAGIC micro-payments abroad, a few in-game purchases in a row, tuition or property wires to a new
# MAGIC country, and big-ticket purchases by customers who usually spend a lot. With these in the data,
# MAGIC amount, payment type and country alone cannot separate fraud. The model has to use behavior:
# MAGIC velocity in the last minutes and how far a payment sits from the customer's own 30-day baseline.

# COMMAND ----------
N_MICRO = 60_000          # single micro-payments, often cross-border
N_MICRO_BURST = 8_000     # 2-4 in-app purchases within minutes
N_LARGE_XB = 15_000       # honest large cross-border transfers
N_BIG_TICKET = 12_000     # big purchases by high-spend customers (sampled, then filtered)
ACCT = "CASE WHEN c.has_cc THEN concat('acct_', c.n, '_cc') ELSE concat('acct_', c.n, '_chk') END"
CTK = "concat(CAST(id AS STRING), '_', CAST(i AS STRING))"   # per-event key inside an incident

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW legit_micro AS
WITH b AS (
  SELECT id, concat('cust_', CAST(pow({u('lm_cust')}, 1.4) * {N_CUSTOMERS} AS INT)) AS customer_id,
         {START_MS} + CAST({u('lm_ts')} * {HIST_MS} AS BIGINT) AS ts_ms,
         {u('lm_x')} AS ux, {u('lm_a')} AS ua, {u('lm_c')} AS uc
  FROM range(0, {N_MICRO}) AS t(id)
)
SELECT concat('txn_lm', id) AS txn_id, b.customer_id, {ACCT} AS account_id, timestamp_millis(ts_ms) AS event_time,
       CAST(round(0.49 + ua * 5.5, 2) AS DOUBLE) AS amount, 'ecommerce' AS payment_type,
       {pick(['digital_goods', 'app_store', 'transit', 'gaming', 'subscriptions'], 'uc')} AS merchant_category,
       c.home_country AS origin_country,
       CASE WHEN ux < .55 THEN {pick(ONLINE_ABROAD, 'ux / 0.55')} ELSE c.home_country END AS dest_country,
       0 AS is_fraud, CAST(NULL AS STRING) AS fraud_pattern
FROM b JOIN cust_profile c USING (customer_id)
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW legit_micro_burst AS
WITH inc AS (
  SELECT id, concat('cust_', CAST(pow({u('lmb_cust')}, 1.4) * {N_CUSTOMERS} AS INT)) AS customer_id,
         {START_MS} + CAST({u('lmb_t')} * ({HIST_MS} - 3600000) AS BIGINT) AS start_ms,
         2 + CAST({u('lmb_n')} * 3 AS INT) AS n_buys,
         {pick(ONLINE_ABROAD, u('lmb_c'))} AS dest_country
  FROM range(0, {N_MICRO_BURST}) AS t(id)
), ev AS (SELECT inc.*, i FROM inc LATERAL VIEW explode(sequence(1, n_buys)) x AS i)
SELECT concat('txn_lb', id, '_', i) AS txn_id, ev.customer_id, {ACCT} AS account_id,
       timestamp_millis(start_ms + i * CAST(60000 + {u('lmb_g', CTK)} * 240000 AS BIGINT)) AS event_time,
       CAST(round(0.99 + {u('lmb_a', CTK)} * 4.0, 2) AS DOUBLE) AS amount, 'ecommerce' AS payment_type,
       'gaming' AS merchant_category, c.home_country AS origin_country, ev.dest_country,
       0 AS is_fraud, CAST(NULL AS STRING) AS fraud_pattern
FROM ev JOIN cust_profile c USING (customer_id)
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW legit_large_xborder AS
WITH b AS (
  SELECT id, concat('cust_', CAST(pow({u('lx_cust')}, 1.4) * {N_CUSTOMERS} AS INT)) AS customer_id,
         {START_MS} + CAST({u('lx_ts')} * {HIST_MS} AS BIGINT) AS ts_ms,
         {u('lx_k')} AS uk, {u('lx_d')} AS ud, {u('lx_a')} AS ua
  FROM range(0, {N_LARGE_XB}) AS t(id)
)
SELECT concat('txn_lx', id) AS txn_id, b.customer_id, concat('acct_', c.n, '_chk') AS account_id,
       timestamp_millis(ts_ms) AS event_time,
       CAST(round(1500 + pow(ua, 1.5) * 20000, 2) AS DOUBLE) AS amount,
       CASE WHEN uk < .6 THEN 'wire' ELSE 'p2p_transfer' END AS payment_type,
       CASE WHEN uk < .6 THEN 'wire_transfer' ELSE 'p2p' END AS merchant_category,
       c.home_country AS origin_country,
       CASE WHEN ud < .45 THEN c.family_country
            WHEN ud < .75 THEN {pick(HIGH_RISK, '(ud - 0.45) / 0.30')}
            ELSE c.travel_country END AS dest_country,
       0 AS is_fraud, CAST(NULL AS STRING) AS fraud_pattern
FROM b JOIN cust_profile c USING (customer_id)
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW legit_big_ticket AS
WITH b AS (
  SELECT id, concat('cust_', CAST(pow({u('lt_cust')}, 1.4) * {N_CUSTOMERS} AS INT)) AS customer_id,
         {START_MS} + CAST({u('lt_ts')} * {HIST_MS} AS BIGINT) AS ts_ms,
         {u('lt_k')} AS uk, {u('lt_a')} AS ua, {u('lt_d')} AS ud
  FROM range(0, {N_BIG_TICKET * 3}) AS t(id)
)
SELECT concat('txn_lt', id) AS txn_id, b.customer_id, {ACCT} AS account_id, timestamp_millis(ts_ms) AS event_time,
       CAST(round(c.base_amount * (4 + ua * 12), 2) AS DOUBLE) AS amount,
       CASE WHEN uk < .4 THEN 'card_present' ELSE 'ecommerce' END AS payment_type,
       {pick(['electronics', 'jewelry', 'furniture', 'travel'], 'uk')} AS merchant_category,
       c.home_country AS origin_country,
       CASE WHEN ud < .05 THEN c.travel_country ELSE c.home_country END AS dest_country,
       0 AS is_fraud, CAST(NULL AS STRING) AS fraud_pattern
FROM b JOIN cust_profile c USING (customer_id)
WHERE c.base_amount > 120
""")

# COMMAND ----------
# MAGIC %md ## Inject the fraud patterns
# MAGIC Victims are drawn from a repeat-victim group, so confirmed fraud history (`fraud_reports`) is a
# MAGIC useful signal, as it is for a real bank.

# COMMAND ----------
CTK = "concat(CAST(id AS STRING), '_', CAST(i AS STRING))"
# >>> how:data_model
# card_testing: a burst of 5-20 small ecommerce payments within 5 minutes on one customer.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW fraud_card_testing AS
WITH inc AS (
  SELECT id, {victim('ct_v')} AS customer_id,
         {START_MS} + CAST({u('ct_t')} * ({HIST_MS} - 3600000) AS BIGINT) AS start_ms,
         5 + CAST({u('ct_n')} * 16 AS INT) AS n_tests,
         {pick(ONLINE_ABROAD, u('ct_c'))} AS dest_country
  FROM range(0, {N_CARD_TESTING}) AS t(id)
), ev AS (SELECT inc.*, i FROM inc LATERAL VIEW explode(sequence(1, n_tests)) x AS i)
SELECT concat('txn_ct', id, '_', i) AS txn_id, ev.customer_id,
       CASE WHEN c.has_cc THEN concat('acct_', c.n, '_cc') ELSE concat('acct_', c.n, '_chk') END AS account_id,
       timestamp_millis(start_ms + CAST(i * (240000.0 / n_tests) AS BIGINT)
                        + CAST({u('ct_j', CTK)} * 5000 AS BIGINT)) AS event_time,
       CAST(round(0.5 + {u('ct_a', CTK)} * 4.5, 2) AS DOUBLE) AS amount,   -- money is DOUBLE, never DECIMAL
       'ecommerce' AS payment_type, 'digital_goods' AS merchant_category,
       c.home_country AS origin_country, ev.dest_country,
       1 AS is_fraud, 'card_testing' AS fraud_pattern
FROM ev JOIN cust_profile c USING (customer_id)
""")
# <<< how:data_model

# account_takeover: 1-3 large wire or p2p transfers to a high-risk country the customer never used.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW fraud_takeover AS
WITH inc AS (
  SELECT id, {victim('ato_v')} AS customer_id,
         {START_MS} + CAST({u('ato_t')} * ({HIST_MS} - 4 * 3600000) AS BIGINT) AS start_ms,
         1 + CAST({u('ato_n')} * 3 AS INT) AS n_tx,
         CASE WHEN {u('ato_k')} < .6 THEN 'wire' ELSE 'p2p_transfer' END AS kind,
         {pick(HIGH_RISK, u('ato_c'))} AS dest_country
  FROM range(0, {N_TAKEOVER}) AS t(id)
), ev AS (SELECT inc.*, i FROM inc LATERAL VIEW explode(sequence(1, n_tx)) x AS i)
SELECT concat('txn_ato', id, '_', i) AS txn_id, ev.customer_id, concat('acct_', c.n, '_chk') AS account_id,
       timestamp_millis(start_ms + i * CAST(300000 + {u('ato_g', CTK)} * 900000 AS BIGINT)) AS event_time,
       CAST(round(2000 + pow({u('ato_a', CTK)}, 1.5) * 18000, 2) AS DOUBLE) AS amount,
       kind AS payment_type, CASE kind WHEN 'wire' THEN 'wire_transfer' ELSE 'p2p' END AS merchant_category,
       c.home_country AS origin_country, ev.dest_country,
       1 AS is_fraud, 'account_takeover' AS fraud_pattern
FROM ev JOIN cust_profile c USING (customer_id)
""")

# amount_spike: one domestic payment far above the customer's usual amount.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW fraud_spike AS
WITH inc AS (
  SELECT id, {victim('as_v')} AS customer_id,
         {START_MS} + CAST({u('as_t')} * ({HIST_MS} - 3600000) AS BIGINT) AS ts_ms,
         CASE WHEN {u('as_k')} < .4 THEN 'card_present' ELSE 'ecommerce' END AS kind,
         {u('as_a')} AS ua
  FROM range(0, {N_SPIKE}) AS t(id)
)
SELECT concat('txn_as', id) AS txn_id, inc.customer_id,
       CASE WHEN c.has_cc THEN concat('acct_', c.n, '_cc') ELSE concat('acct_', c.n, '_chk') END AS account_id,
       timestamp_millis(ts_ms) AS event_time,
       CAST(round(c.base_amount * (8 + ua * 22), 2) AS DOUBLE) AS amount,
       kind AS payment_type, CASE WHEN ua < .5 THEN 'electronics' ELSE 'jewelry' END AS merchant_category,
       c.home_country AS origin_country, c.home_country AS dest_country,
       1 AS is_fraud, 'amount_spike' AS fraud_pattern
FROM inc JOIN cust_profile c USING (customer_id)
""")

spark.sql("""
INSERT OVERWRITE transactions
SELECT * FROM legit_random
UNION ALL SELECT * FROM legit_bills
UNION ALL SELECT * FROM legit_micro
UNION ALL SELECT * FROM legit_micro_burst
UNION ALL SELECT * FROM legit_large_xborder
UNION ALL SELECT * FROM legit_big_ticket
UNION ALL SELECT * FROM fraud_card_testing
UNION ALL SELECT * FROM fraud_takeover
UNION ALL SELECT * FROM fraud_spike
""")

# COMMAND ----------
# MAGIC %md ## Fraud reports, labels and the Kafka-shaped history
# MAGIC A fraud report lands 1 to 30 days after the payment, so the confirmed-fraud feature can never see
# MAGIC the payment it is scoring. Reports after the anchor have not arrived yet and are left out.

# COMMAND ----------
spark.sql(f"""
INSERT OVERWRITE fraud_reports
SELECT txn_id, customer_id, reported_at FROM (
  SELECT txn_id, customer_id,
         timestamp_millis(unix_millis(event_time) + CAST((1 + {u('fr_d', 'txn_id')} * 29) * {DAY} AS BIGINT)) AS reported_at
  FROM transactions WHERE is_fraud = 1)
WHERE reported_at < timestamp_millis({ANCHOR_MS})
""")

spark.sql(f"""
INSERT OVERWRITE labels
SELECT txn_id, customer_id, event_time, amount, payment_type, origin_country, dest_country, is_fraud
FROM transactions
WHERE event_time >= timestamp_millis({ANCHOR_MS - LABEL_DAYS * DAY})
""")

# Same fields as the Kafka event, under key/value, plus the record timestamp the Stream backfill orders by.
# One record is stamped two hours ahead so the backfill range overlaps live ingestion, which lets the
# managed backfill merge right after the pipeline starts instead of after two days.
from pyspark.sql import functions as F
tx = spark.table("transactions")
newest = tx.orderBy(F.col("event_time").desc()).select("txn_id").first()[0]
history = tx.select(
    F.col("customer_id").alias("key"),
    F.struct(*[F.col(c) for c in fc.EVENT_FIELDS]).alias("value"),
    F.when(F.col("txn_id") == newest, F.current_timestamp() + F.expr("INTERVAL 2 HOURS"))
     .otherwise(F.col("event_time")).alias("stream_record_timestamp"),
)
history.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.{fc.HISTORY}")

# COMMAND ----------
# MAGIC %md ## Customer pool for the console

# COMMAND ----------
# Customer pool for the console's payment generator, so the console needs no SQL warehouse to load it
# (customer_id, home_country, account_id; one JSON object per line).
import os

spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.artifacts")
CONSOLE_CUSTOMERS_FILE = f"/Volumes/{catalog}/{schema}/artifacts/console_customers.json"
_acct = spark.catalog.tableExists(f"{catalog}.{schema}.accounts")
_pool = spark.sql(f"""
    SELECT c.customer_id, c.home_country, {'max_by(a.account_id, a.opened_at)' if _acct else 'CAST(NULL AS STRING)'} AS account_id
    FROM `{catalog}`.`{schema}`.customers c
    {f'LEFT JOIN `{catalog}`.`{schema}`.accounts a ON a.customer_id = c.customer_id' if _acct else ''}
    GROUP BY c.customer_id, c.home_country ORDER BY xxhash64(c.customer_id) LIMIT 100000""").toPandas()
_pool.to_json(CONSOLE_CUSTOMERS_FILE, orient="records", lines=True)
print(f"Wrote {len(_pool):,} customers to {CONSOLE_CUSTOMERS_FILE} for the console.")

# COMMAND ----------
# MAGIC %md ## Verify

# COMMAND ----------
for t in ["customers", "accounts", "transactions", "fraud_reports", "labels", fc.HISTORY]:
    print(f"{t:24s} {spark.table(t).count():>12,}")
display(spark.sql("""
SELECT coalesce(fraud_pattern, 'legit') AS pattern, count(*) AS payments,
       round(avg(amount), 2) AS avg_amount,
       round(avg(CASE WHEN origin_country <> dest_country THEN 1 ELSE 0 END), 3) AS cross_border_share
FROM transactions GROUP BY 1 ORDER BY 2 DESC"""))
display(spark.sql("SELECT round(avg(is_fraud), 4) AS fraud_rate, count(*) AS label_rows FROM labels"))
schema_types = dict(spark.table("transactions").dtypes)
assert schema_types["amount"] == "double", schema_types
