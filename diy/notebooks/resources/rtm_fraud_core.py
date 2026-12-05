"""Shared DIY core for the RTM fraud accelerator.

Pure Python + PySpark types, no notebook globals. Imported by the notebooks (`from resources.rtm_fraud_core import *`)
and by the serverless Lakeflow pipeline variant, so the schema, state logic, rules and model features have a single
implementation.
"""

from __future__ import annotations

import math
from typing import Iterator

from pyspark.sql import Row
from pyspark.sql import types as T
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

# --- Shared payment event schema (topic key = customer_id) ---------------------------------------------------------
PAYMENT_SCHEMA = T.StructType([
    T.StructField("txn_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("account_id", T.StringType()),
    T.StructField("event_time", T.StringType()),         # ISO-8601 UTC with ms, e.g. 2026-12-02T18:04:05.123Z
    T.StructField("amount", T.DoubleType()),
    T.StructField("payment_type", T.StringType()),       # card_present | ecommerce | p2p_transfer | wire | ach
    T.StructField("merchant_category", T.StringType()),
    T.StructField("origin_country", T.StringType()),
    T.StructField("dest_country", T.StringType()),
])
PAYMENT_FIELDS = [f.name for f in PAYMENT_SCHEMA.fields]
PAYMENT_JSON_SCHEMA = """{
  "type": "object",
  "properties": {
    "txn_id":            {"type": "string"},
    "customer_id":       {"type": "string"},
    "account_id":        {"type": "string"},
    "event_time":        {"type": "string", "format": "date-time"},
    "amount":            {"type": "number"},
    "payment_type":      {"type": "string"},
    "merchant_category": {"type": "string"},
    "origin_country":    {"type": "string"},
    "dest_country":      {"type": "string"}
  }
}"""
DECISIONS = ("APPROVE", "STEP_UP", "DECLINE")

# --- Reference constants (match the Feature Views track's data generator) -----------------------------------------
HOME = ["US", "GB", "CA", "MX", "DE", "FR", "IN"]
TRAVEL = ["ES", "IT", "JP", "FR", "GB", "MX", "CA", "PT", "TH", "GR"]
FAMILY = ["MX", "IN", "PH", "PL", "NG", "VN", "CO", "GB"]
ONLINE_ABROAD = ["GB", "IE", "NL", "CN", "US", "DE"]
HIGH_RISK = ["NG", "RO", "UA", "VN", "KH", "BR", "HK", "AE", "TR", "PH"]
_HIGH_RISK = set(HIGH_RISK)

# --- Per-customer state ---------------------------------------------------------------------------------------------
TTL_RECENT_MS = 10 * 60 * 1000
TTL_PROFILE_MS = 30 * 24 * 3600 * 1000
TTL_DEST_MS = 90 * 24 * 3600 * 1000
WINDOW_5M_MS, WINDOW_10M_MS = 5 * 60 * 1000, 10 * 60 * 1000

_recent_schema = T.StructType([T.StructField("event_ms", T.LongType()), T.StructField("amount", T.DoubleType())])
_profile_schema = T.StructType([T.StructField("n", T.LongType()), T.StructField("mean", T.DoubleType()),
                                T.StructField("m2", T.DoubleType())])
_dest_key_schema = T.StructType([T.StructField("dest_country", T.StringType())])
_dest_val_schema = T.StructType([T.StructField("first_seen_ms", T.LongType())])

STATE_FEATURES = [
    T.StructField("txn_count_5m", T.LongType()),
    T.StructField("amount_sum_10m", T.DoubleType()),
    T.StructField("amount_n", T.LongType()),
    T.StructField("amount_mean", T.DoubleType()),
    T.StructField("amount_std", T.DoubleType()),
    T.StructField("is_new_dest", T.BooleanType()),
]
STATE_OUTPUT_SCHEMA = T.StructType(
    list(PAYMENT_SCHEMA.fields) + [T.StructField("kafka_ts", T.TimestampType()),
                                   T.StructField("event_ts", T.TimestampType())] + STATE_FEATURES)


# >>> how:diy_state
class CustomerStateProcessor(StatefulProcessor):
    """Per-customer velocity, amount profile and destination history; one output row per input payment.

    Features are emitted BEFORE the payment is folded into state (score before update).
    """

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.recent = handle.getListState("recent", _recent_schema, TTL_RECENT_MS)
        self.profile = handle.getValueState("profile", _profile_schema, TTL_PROFILE_MS)
        self.dests = handle.getMapState("dests", _dest_key_schema, _dest_val_schema, TTL_DEST_MS)

    def handleInitialState(self, key, initialState: Row, timerValues) -> None:
        """Seed state from history (DIY backfill; the Feature Views track's counterpart is StreamBackfillSource)."""
        self.profile.update((int(initialState["n"]), float(initialState["mean"]), float(initialState["m2"])))
        for d in initialState["dests"] or []:
            self.dests.updateValue((d,), (int(initialState["last_event_ms"]),))

    def handleInputRows(self, key, rows, timerValues) -> Iterator[Row]:
        for row in rows:  # Real-Time Mode delivers one row per call
            ev = row["event_ts"]
            now_ms = int(ev.timestamp() * 1000) if ev else timerValues.getCurrentProcessingTimeInMs()
            amount = float(row["amount"] or 0.0)

            recent = [r for r in (self.recent.get() if self.recent.exists() else []) if now_ms - r[0] <= WINDOW_10M_MS]
            count_5m = sum(1 for r in recent if now_ms - r[0] <= WINDOW_5M_MS)
            sum_10m = float(sum(r[1] for r in recent))
            n, mean, m2 = self.profile.get() if self.profile.exists() else (0, 0.0, 0.0)
            std = math.sqrt(m2 / n) if n > 1 else 0.0
            dest = row["dest_country"] or ""
            is_new_dest = bool(dest) and not self.dests.containsKey((dest,))

            yield Row(**{f: row[f] for f in PAYMENT_FIELDS}, kafka_ts=row["kafka_ts"], event_ts=ev,
                      txn_count_5m=count_5m, amount_sum_10m=sum_10m, amount_n=n,
                      amount_mean=mean if n else None, amount_std=std if n > 1 else None, is_new_dest=is_new_dest)

            self.recent.put(recent + [(now_ms, amount)])
            n1 = n + 1
            delta = amount - mean
            mean1 = mean + delta / n1
            self.profile.update((n1, mean1, m2 + delta * (amount - mean1)))
            if is_new_dest:
                self.dests.updateValue((dest,), (now_ms,))

    def close(self) -> None:
        pass
# <<< how:diy_state


# --- Rules (01_rules_kafka) -------------------------------------------------------------------------------------------------
DEFAULT_BASELINE = (60.0, 30.0)  # (mean, std) until a customer has 5 payments of history
DECLINE_AT, STEP_UP_AT = 70, 40


def amount_z(amount, n, mean, std) -> float:
    if not n or n < 5:
        mean, std = DEFAULT_BASELINE
    return ((amount or 0.0) - float(mean or 0.0)) / max(float(std or 0.0), 0.25 * float(mean or 1.0), 1.0)


# >>> how:diy_rules
def rule_points(amount, payment_type, category, dest, home, count_5m, n, mean, std, is_new_dest):
    """Explainable point rules -> (score 0-100, reasons, amount z-score)."""
    pts, why = 0, []
    amount = amount or 0.0
    count_5m = count_5m or 0
    z = amount_z(amount, n, mean, std)
    if count_5m >= 10:
        pts += 50; why.append(f"velocity {count_5m}/5m")
    elif count_5m >= 5:
        pts += 35; why.append(f"velocity {count_5m}/5m")
    elif count_5m >= 3:
        pts += 15; why.append(f"velocity {count_5m}/5m")
    if 0 < amount <= 5 and count_5m >= 3:
        pts += 25; why.append("micro-payment burst")
    if z >= 8:
        pts += 45; why.append(f"amount {z:.0f}σ")
    elif z >= 4:
        pts += 25; why.append(f"amount {z:.0f}σ")
    elif z >= 2.5:
        pts += 10; why.append(f"amount {z:.1f}σ")
    if is_new_dest and dest and dest != home:
        pts += 20; why.append(f"first payment to {dest}")
    if dest in _HIGH_RISK:
        pts += 30; why.append(f"high-risk destination {dest}")
    pts += {"wire": 10, "p2p_transfer": 8, "ecommerce": 3}.get(payment_type, 0)
    pts += {"gift_cards": 15, "crypto": 15, "electronics": 8, "jewelry": 8}.get(category, 0)
    return min(pts, 100), why, float(z)
# <<< how:diy_rules


def rule_decision(score: int) -> str:
    return "DECLINE" if score >= DECLINE_AT else "STEP_UP" if score >= STEP_UP_AT else "APPROVE"


# --- Model features (02_ml_lakebase): single source of truth for training and streaming -----------------------------------
PT_RISK = {"card_present": 0.0, "ach": 0.1, "ecommerce": 0.3, "p2p_transfer": 0.7, "wire": 0.9}
CAT_RISK = {"gift_cards": 1.0, "crypto": 1.0, "electronics": 0.6, "jewelry": 0.7, "gaming": 0.3,
            "travel": 0.2, "transfer": 0.4, "digital_goods": 0.3}
MODEL_FEATURES = ["log_amount", "amount_z", "txn_count_5m", "amount_sum_10m_log", "is_new_dest",
                  "is_cross_border", "is_high_risk_dest", "payment_type_risk", "category_risk", "history_n_log",
                  "micro_burst"]


# >>> how:diy_features
def model_features(amount, payment_type, category, dest, home, count_5m, sum_10m, n, mean, std, is_new_dest):
    # Clamp at 0: real streams carry refunds and reversals (negative amounts); log1p is undefined below -1.
    amount = max(float(amount or 0.0), 0.0)
    sum_10m = max(float(sum_10m or 0.0), 0.0)
    z = amount_z(amount, n, mean, std)
    cross = bool(dest) and dest != home
    return [math.log1p(amount), max(min(z, 50.0), -10.0), float(count_5m or 0), math.log1p(float(sum_10m or 0.0)),
            float(bool(is_new_dest) and cross), float(cross), float(dest in _HIGH_RISK),
            PT_RISK.get(payment_type, 0.2), CAT_RISK.get(category, 0.0), math.log1p(int(n or 0)),
            float(0.0 < amount <= 5.0 and (count_5m or 0) >= 3)]
# <<< how:diy_features


def model_decision(p: float, t_step_up: float, t_decline: float) -> str:
    return "DECLINE" if p >= t_decline else "STEP_UP" if p >= t_step_up else "APPROVE"


# --- DIY backfill: seed per-customer state from history --------------------------------------------------------------
def initial_state_from_history(history_df):
    """history (customer_id, amount, dest_country, event_ms) -> GroupedData for transformWithState(initialState=...).

    Same semantics as the streaming state: cumulative amount profile (population variance) and destinations seen.
    The 10-minute velocity window is not seeded; it is only relevant for live traffic.

    The aggregate runs as a normal batch job and is collected into a LOCAL relation, so the RTM query plan carries no
    scan/aggregate stages for it (in Real-Time Mode every stage holds task slots for the life of the query).
    """
    from pyspark.sql import functions as F
    rows = (history_df.groupBy("customer_id")
            .agg(F.count("*").alias("n"), F.avg("amount").alias("mean"),
                 (F.var_pop("amount") * F.count("*")).alias("m2"),
                 F.collect_set("dest_country").alias("dests"), F.max("event_ms").alias("last_event_ms"))
            .collect())
    local = history_df.sparkSession.createDataFrame(
        rows, "customer_id string, n long, mean double, m2 double, dests array<string>, last_event_ms long").coalesce(1)
    return local.groupBy("customer_id")


# --- Per-row wall clock --------------------------------------------------------------------------------------------
def wallclock_ts():
    """Per-row UTC timestamp Column.

    In Real-Time Mode `current_timestamp()` is evaluated once per (long-running) batch, so every row of a 5-minute batch
    would share one value. A non-deterministic Python UDF is evaluated per row.
    """
    from datetime import datetime, timezone

    from pyspark.sql.functions import udf
    return udf(lambda: datetime.now(timezone.utc), T.TimestampType()).asNondeterministic()()


DECISIONS_DDL = """CREATE TABLE IF NOT EXISTS {t} (
  txn_id text PRIMARY KEY, customer_id text, amount double precision, payment_type text, merchant_category text,
  origin_country text, dest_country text, txn_count_5m bigint, amount_sum_10m double precision,
  amount_z double precision, is_new_dest boolean, rule_score integer, reasons text, fraud_probability double precision,
  decision text, model_version text, event_ts timestamptz, kafka_ts timestamptz, decision_ts timestamptz,
  processing_latency_ms bigint,
  commit_ts timestamptz NOT NULL DEFAULT clock_timestamp());
ALTER TABLE {t} ADD COLUMN IF NOT EXISTS commit_ts timestamptz NOT NULL DEFAULT clock_timestamp();
CREATE INDEX IF NOT EXISTS {n}_decision_ts_idx ON {t} (decision_ts, txn_id);
CREATE INDEX IF NOT EXISTS {n}_commit_ts_idx ON {t} (commit_ts, txn_id);"""


# --- Enrichment + model loading helpers (keep UDF closures small) -------------------------------------------------
def local_customers(spark, table: str):
    """Collect the customer reference table into a LOCAL relation (driver-side rows, no scan stage).

    In Real-Time Mode every stage of a query runs at once and holds task slots. A broadcast join against a Delta table
    adds that table's scan stage (one task per file split) to every query's slot budget. A local relation has no scan
    stage, so the budget stays at source partitions + shuffle partitions.
    """
    rows = spark.table(table).select("customer_id", "home_country", "segment").collect()
    # coalesce(1): createDataFrame over many rows is parallelized across defaultParallelism (= all cluster cores),
    # which would add a stage that wide to every RTM query.
    return spark.createDataFrame(rows, "customer_id string, home_country string, segment string").coalesce(1)


def enrich_with_customers(df, customers_df):
    """Broadcast stream-static join (the only join type Real-Time Mode supports) instead of a dict captured in a UDF.

    Large Python closures are shipped as broadcast files, which is fragile on long-running RTM tasks; a broadcast
    join keeps UDF closures tiny.
    """
    from pyspark.sql import functions as F
    return df.join(F.broadcast(customers_df.select("customer_id", "home_country", "segment")), "customer_id", "left")


_MODEL_CACHE: dict = {}


def load_model_cached(path: str):
    """Load a pickled model once per Python worker (from a UC Volume path) and reuse it for every row."""
    m = _MODEL_CACHE.get(path)
    if m is None:
        import pickle
        with open(path, "rb") as f:
            m = _MODEL_CACHE[path] = pickle.load(f)
    return m


# --- Real-Time Mode progress metrics --------------------------------------------------------------------------------
def rtm_latency(progress: dict | None) -> dict:
    """Find RTM latency percentiles (e2eLatencyMs, processingLatencyMs, sourceQueuingLatencyMs) anywhere in a
    StreamingQuery.lastProgress dict, so callers don't depend on where the runtime nests them."""
    found: dict = {}

    def walk(o):
        if isinstance(o, dict):
            for k, v in o.items():
                if k in ("e2eLatencyMs", "processingLatencyMs", "sourceQueuingLatencyMs") and isinstance(v, dict):
                    found.setdefault(k, v)
                else:
                    walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    walk(progress or {})
    return found
