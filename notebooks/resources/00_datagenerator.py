# Databricks notebook source
# MAGIC %md
# MAGIC # Payment generator (`%run ./resources/00_datagenerator`, after `00_config` and `00_reference_data`)
# MAGIC
# MAGIC Produces **shared-schema** payments to `kafka_topic` (key = `customer_id`) over MSK IAM. Patterns follow
# MAGIC the Feature Views add-on: everyday spend, legit travel and cross-border look-alikes, **card testing**
# MAGIC bursts, **account takeover** transfers to high-risk countries, and **amount spikes**.
# MAGIC
# MAGIC Ground truth never goes on the topic. Each injected pattern's `txn_id`s are buffered on the driver and written
# MAGIC to the Delta side table `generated_labels` by `flush_labels()`, so decision accuracy can be measured afterwards.
# MAGIC
# MAGIC **Run this before starting Real-Time Mode queries, and call `flush_labels()` after stopping them.** On an RTM
# MAGIC cluster every query, batch included, needs task slots for all its stages at once, so batch Spark work must not
# MAGIC compete with running RTM queries. Producing to Kafka uses no Spark.

# COMMAND ----------

import json
import random
import time
import uuid
import zlib
from datetime import datetime, timezone

from confluent_kafka import Producer

producer = Producer({**kafka_client_conf(), "linger.ms": 5, "acks": "1"})

# A working set of real customers from the reference table, with a stable per-customer usual amount.
_pool = [r.asDict() for r in spark.table(CUSTOMERS).orderBy(F.xxhash64("customer_id")).limit(2_000).collect()]
for c in _pool:
    c["base_amount"] = round(15 + zlib.crc32(c["customer_id"].encode()) % 9000 / 100.0, 2)  # 15 to 105
    c["traveler"] = zlib.crc32((c["customer_id"] + "t").encode()) % 10 == 0

LABELS = f"`{catalog}`.`{schema}`.generated_labels"
spark.sql(f"CREATE TABLE IF NOT EXISTS {LABELS} (txn_id STRING, customer_id STRING, pattern STRING, "
          f"is_fraud INT, produced_at TIMESTAMP)")
_label_buf: list[tuple] = []


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _payment(c: dict, amount: float, payment_type: str, category: str, dest: str | None = None) -> dict:
    return {"txn_id": f"txn_{uuid.uuid4().hex[:16]}", "customer_id": c["customer_id"],
            "account_id": f"acct_{c['customer_id'][5:]}_1", "event_time": _now_iso(),
            "amount": round(amount, 2), "payment_type": payment_type, "merchant_category": category,
            "origin_country": c["home_country"], "dest_country": dest or c["home_country"]}


def send(p: dict, pattern: str = "normal", is_fraud: int = 0) -> None:
    producer.produce(kafka_topic, key=p["customer_id"], value=json.dumps(p))
    producer.poll(0)
    if pattern != "normal":
        _label_buf.append((p["txn_id"], p["customer_id"], pattern, is_fraud, datetime.now(timezone.utc)))


def flush_labels() -> None:
    """Write buffered labels to Delta (a Spark batch write). Call when no RTM queries are running."""
    producer.flush(30)
    if _label_buf:
        spark.createDataFrame(_label_buf, "txn_id string, customer_id string, pattern string, is_fraud int, "
                                          "produced_at timestamp").write.mode("append").saveAsTable(LABELS)
        _label_buf.clear()


def normal_payment() -> dict:
    c = random.choice(_pool)
    r = random.random()
    if c["traveler"] and r < 0.3:  # legit look-alike: spending abroad while travelling
        return _payment(c, max(3.0, random.gauss(c["base_amount"], 15) + 5), "card_present",
                        random.choice(["dining", "travel", "retail"]), random.choice(TRAVEL))
    if r < 0.05:  # legit look-alike: cross-border online shopping
        return _payment(c, random.uniform(2, 60), "ecommerce", "digital_goods", random.choice(ONLINE_ABROAD))
    if r < 0.08:  # legit look-alike: family remittance
        return _payment(c, random.uniform(100, 600), "p2p_transfer", "transfer", random.choice(FAMILY))
    if r < 0.085:  # legit look-alike: large family wire, often to a high-risk country
        return _payment(c, random.uniform(800, 5_000), "wire", "transfer", random.choice(FAMILY))
    pt = random.choices(["card_present", "ecommerce", "ach"], [0.6, 0.3, 0.1])[0]
    return _payment(c, max(1.0, random.gauss(c["base_amount"], c["base_amount"] * 0.35)), pt,
                    random.choice(["grocery", "fuel", "dining", "retail", "utilities"]))


# --- Fraud patterns (each returns the list of payments it produced) ---------------------------------------

def card_testing(c: dict | None = None, n: int | None = None, gap_s: float = 0.4) -> list[dict]:
    """5 to 20 tiny ecommerce payments within seconds, abroad (stolen card being tested)."""
    c = c or random.choice(_pool)
    out = []
    dest = random.choice(ONLINE_ABROAD)
    for _ in range(n or random.randint(5, 20)):
        p = _payment(c, random.uniform(0.5, 5.0), "ecommerce", "digital_goods", dest)
        send(p, "card_testing", 1)
        out.append(p)
        time.sleep(gap_s)
    return out


def account_takeover(c: dict | None = None) -> list[dict]:
    """1 to 3 large wires or p2p transfers to a high-risk country the customer never used."""
    c = c or random.choice(_pool)
    out = []
    dest = random.choice(HIGH_RISK)
    for _ in range(random.randint(1, 3)):
        p = _payment(c, random.uniform(1_500, 9_000), random.choice(["wire", "p2p_transfer"]), "transfer", dest)
        send(p, "account_takeover", 1)
        out.append(p)
        time.sleep(1.0)
    return out


def amount_spike(c: dict | None = None) -> list[dict]:
    """One payment at 8x to 30x the customer's usual amount."""
    c = c or random.choice(_pool)
    p = _payment(c, c["base_amount"] * random.uniform(8, 30), "ecommerce", random.choice(["electronics", "jewelry"]))
    send(p, "amount_spike", 1)
    return [p]


def legit_burst(c: dict | None = None) -> list[dict]:
    """Legit look-alike: 5 to 12 small in-app (gaming) purchases within seconds, at home. Labelled is_fraud=0."""
    c = c or random.choice(_pool)
    out = []
    for _ in range(random.randint(5, 12)):
        p = _payment(c, random.uniform(0.99, 4.99), "ecommerce", "gaming")
        send(p, "legit_burst", 0)
        out.append(p)
        time.sleep(0.4)
    return out


def inject_fraud_pattern(pattern: str) -> list[dict]:
    fns = {"card_testing": card_testing, "account_takeover": account_takeover, "amount_spike": amount_spike,
           "legit_burst": legit_burst}
    if pattern not in fns:
        raise ValueError(f"unknown pattern {pattern!r}; choose from {list(fns)}")
    out = fns[pattern]()
    producer.flush(30)
    print(f"injected {pattern}: {len(out)} payment(s) for {out[0]['customer_id']}")
    return out


def run_baseline_generator(duration_seconds: int = 60, tps: int = 20, fraud_rate: float = 0.0) -> int:
    """Steady everyday traffic. fraud_rate > 0 mixes in random fraud patterns (labelled)."""
    print(f"baseline traffic: {tps} payments/s for {duration_seconds}s (fraud_rate={fraud_rate})")
    sent, end = 0, time.time() + duration_seconds
    while time.time() < end:
        t0 = time.time()
        for _ in range(tps):
            send(normal_payment())
            sent += 1
        if fraud_rate and random.random() < fraud_rate:
            sent += len(random.choice([card_testing, account_takeover, amount_spike])())
        time.sleep(max(0.0, 1.0 - (time.time() - t0)))
    producer.flush(30)
    print(f"sent {sent} payments")
    return sent


print(f"generator ready: {len(_pool):,} customers, topic {kafka_topic}")
