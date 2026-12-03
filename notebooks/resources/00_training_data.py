# Databricks notebook source
# MAGIC %md
# MAGIC # Labeled history + training features (`%run ./resources/00_training_data`, after `00_customer_state`)
# MAGIC
# MAGIC 1. Simulates 60 days of payments for a few thousand customers: everyday spend, legit look-alikes, and labelled
# MAGIC    card testing, account takeover and amount spikes. Written to `payment_history`.
# MAGIC 2. Recomputes, **in batch**, exactly the features the streaming `CustomerStateProcessor` emits:
# MAGIC    - prior events only (score before update)
# MAGIC    - a cumulative amount profile (ValueState with Welford), with population standard deviation
# MAGIC    - first-ever destination per customer
# MAGIC
# MAGIC    This is the DIY cost of training/serving parity: you keep two implementations in sync by hand. The
# MAGIC    Feature Views add-on defines features once and gets point-in-time training sets for free.
# MAGIC 3. `model_features(...)` is the **single** function that turns those signals into the model vector, used
# MAGIC    both here and in the streaming UDF.

# COMMAND ----------

import numpy as np
import pandas as pd

HISTORY = f"`{catalog}`.`{schema}`.payment_history"
# model_features(), MODEL_FEATURES, PT_RISK, CAT_RISK come from rtm_fraud_core

# COMMAND ----------

def simulate_history(n_customers: int = 3_000, days: int = 60, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    cust = (spark.table(CUSTOMERS).orderBy(F.xxhash64("customer_id")).limit(n_customers)
            .select("customer_id", "home_country").toPandas())
    cust["base"] = 15 + rng.random(len(cust)) * 90
    cust["traveler"] = rng.random(len(cust)) < 0.1
    end_ms = int(pd.Timestamp.now(tz="UTC").timestamp() * 1000) - 3_600_000
    start_ms = end_ms - days * 86_400_000
    rows = []

    def add(c, ts, amt, pt, cat, dest, pattern="normal", fraud=0):
        rows.append((c.customer_id, int(ts), round(float(amt), 2), pt, cat, c.home_country, dest, pattern, fraud))

    for c in cust.itertuples():
        for ts in np.sort(rng.integers(start_ms, end_ms, rng.poisson(1.5 * days))):
            r = rng.random()
            if c.traveler and r < 0.3:
                add(c, ts, max(3, rng.normal(c.base + 5, 15)), "card_present", "travel", TRAVEL[rng.integers(len(TRAVEL))])
            elif r < 0.05:
                add(c, ts, rng.uniform(2, 60), "ecommerce", "digital_goods", ONLINE_ABROAD[rng.integers(len(ONLINE_ABROAD))])
            elif r < 0.08:
                add(c, ts, rng.uniform(100, 600), "p2p_transfer", "transfer", FAMILY[rng.integers(len(FAMILY))])
            elif r < 0.09:  # legit look-alike: large family wire, often to a high-risk country
                add(c, ts, rng.uniform(800, 5_000), "wire", "transfer", FAMILY[rng.integers(len(FAMILY))],
                    "legit_large_wire")
            else:
                add(c, ts, max(1, rng.normal(c.base, c.base * 0.35)),
                    ["card_present", "ecommerce", "ach"][rng.choice(3, p=[.6, .3, .1])],
                    ["grocery", "fuel", "dining", "retail", "utilities"][rng.integers(5)], c.home_country)
    # legit look-alike: in-app micro-payment bursts (5-12 small gaming payments within minutes, at home)
    for c in cust.sample(frac=0.15, random_state=seed + 1).itertuples():
        t0 = int(rng.integers(start_ms, end_ms))
        for i in range(rng.integers(5, 13)):
            add(c, t0 + i * int(rng.integers(10_000, 40_000)), rng.uniform(0.99, 4.99), "ecommerce", "gaming",
                c.home_country, "legit_burst")
    victims = cust.sample(frac=0.2, random_state=seed)
    for c in victims.itertuples():
        t0 = int(rng.integers(start_ms + 7 * 86_400_000, end_ms))
        kind = rng.choice(["card_testing", "account_takeover", "amount_spike"], p=[0.4, 0.3, 0.3])
        if kind == "card_testing":
            dest = ONLINE_ABROAD[rng.integers(len(ONLINE_ABROAD))]
            for i in range(rng.integers(5, 21)):
                add(c, t0 + i * int(rng.integers(5_000, 25_000)), rng.uniform(0.5, 5), "ecommerce", "digital_goods",
                    dest, kind, 1)
        elif kind == "account_takeover":
            dest = HIGH_RISK[rng.integers(len(HIGH_RISK))]
            for i in range(rng.integers(1, 4)):
                add(c, t0 + i * 60_000, rng.uniform(1_500, 9_000), ["wire", "p2p_transfer"][rng.integers(2)],
                    "transfer", dest, kind, 1)
        else:
            add(c, t0, c.base * rng.uniform(8, 30), "ecommerce", ["electronics", "jewelry"][rng.integers(2)],
                c.home_country, kind, 1)
    df = pd.DataFrame(rows, columns=["customer_id", "event_ms", "amount", "payment_type", "merchant_category",
                                     "home_country", "dest_country", "pattern", "is_fraud"])
    df["txn_id"] = [f"hist_{i:08d}" for i in range(len(df))]
    return df


def history_with_state_features():
    """Batch replica of CustomerStateProcessor: prior-only windows and a cumulative amount profile."""
    by_c = "PARTITION BY customer_id ORDER BY event_ms"
    return spark.sql(f"""
      SELECT *,
        count(*)        OVER ({by_c} RANGE BETWEEN 300000 PRECEDING AND 1 PRECEDING)           AS txn_count_5m,
        coalesce(sum(amount) OVER ({by_c} RANGE BETWEEN 600000 PRECEDING AND 1 PRECEDING), 0.0) AS amount_sum_10m,
        count(*)        OVER ({by_c} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)          AS amount_n,
        avg(amount)     OVER ({by_c} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)          AS amount_mean,
        stddev_pop(amount) OVER ({by_c} ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)       AS amount_std,
        row_number() OVER (PARTITION BY customer_id, dest_country ORDER BY event_ms) = 1        AS is_new_dest
      FROM {HISTORY}""")


try:
    _regen = dbutils.widgets.get("regenerate_history").strip().lower() == "true"
except Exception:
    _regen = False
if _regen or not spark.catalog.tableExists(HISTORY.replace("`", "")):
    spark.createDataFrame(simulate_history()).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(HISTORY)
hist = spark.table(HISTORY)
print(f"{HISTORY}: {hist.count():,} payments, fraud rate "
      f"{hist.agg(F.avg('is_fraud')).first()[0]:.2%}")
