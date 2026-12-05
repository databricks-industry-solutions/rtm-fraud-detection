# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 · Define the batch Feature Views
# MAGIC One set of declarative `Feature` objects powers point-in-time training **and** online scoring.
# MAGIC Everything is keyed on `customer_id`, which every payment carries.
# MAGIC
# MAGIC | Feature | Source | Function | Question it answers |
# MAGIC |---|---|---|---|
# MAGIC | `customer_txn_count_90d` | `transactions` | Count, 90 days | How active is this customer? |
# MAGIC | `customer_avg_amount_90d` | `transactions` | Avg, 90 days | Is this amount normal for them? |
# MAGIC | `customer_distinct_dest_countries_30d` | `transactions` | ApproxCountDistinct, 30 days | Do they pay abroad? |
# MAGIC | `customer_fraud_reports_90d` | `fraud_reports` | Count, 90 days | Confirmed fraud history |
# MAGIC
# MAGIC Request fields (`amount`, `payment_type`, `origin_country`, `dest_country`) arrive with the
# MAGIC payment, so they are `RequestSource` features: no lookup and no freshness delay.
# MAGIC
# MAGIC The confirmed-fraud feature reads `fraud_reports` on `reported_at`, the day the bank learned of
# MAGIC the fraud, so a training row only sees reports that existed when the payment happened.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys
from datetime import timedelta
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)

from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities import (
    DeltaTableSource, RequestSource, FieldDefinition, ScalarDataType, ColumnSelection,
    AggregationFunction, Count, Avg, ApproxCountDistinct, SlidingWindow,
)
fe = FeatureEngineeringClient()


def feature(name, **kwargs):
    return fc.get_or_create_feature(fe, catalog, schema, name, **kwargs)


def sliding(days):
    """Materializable batch window, recomputed daily."""
    return SlidingWindow(window_duration=timedelta(days=days), slide_duration=timedelta(days=1))

# COMMAND ----------
# MAGIC %md ## Windowed aggregations over Delta tables
# MAGIC `entity` and `timeseries_column` live on the feature, not the source, and the window lives inside
# MAGIC `AggregationFunction`.

# COMMAND ----------
# >>> how:batch_features
txns = DeltaTableSource(catalog_name=catalog, schema_name=schema, table_name="transactions")
reports = DeltaTableSource(catalog_name=catalog, schema_name=schema, table_name="fraud_reports")

batch = [
    feature("customer_txn_count_90d", description="Payments by the customer, last 90 days",
            source=txns, entity=["customer_id"], timeseries_column="event_time",
            function=AggregationFunction(Count(input="txn_id"), sliding(90))),
    feature("customer_avg_amount_90d", description="Average payment amount, last 90 days",
            source=txns, entity=["customer_id"], timeseries_column="event_time",
            function=AggregationFunction(Avg(input="amount"), sliding(90))),
    feature("customer_distinct_dest_countries_30d", description="Distinct destination countries, last 30 days",
            source=txns, entity=["customer_id"], timeseries_column="event_time",
            function=AggregationFunction(ApproxCountDistinct(input="dest_country"), sliding(30))),
    feature("customer_fraud_reports_90d", description="Confirmed fraud reports, last 90 days",
            source=reports, entity=["customer_id"], timeseries_column="reported_at",
            function=AggregationFunction(Count(input="txn_id"), sliding(90))),
]
# <<< how:batch_features

# COMMAND ----------
# MAGIC %md ## Request-time features

# COMMAND ----------
request_source = RequestSource(schema=(
    [FieldDefinition(name=c, data_type=ScalarDataType.DOUBLE) for c in fc.REQUEST_DOUBLE]
    + [FieldDefinition(name=c, data_type=ScalarDataType.STRING) for c in fc.REQUEST_STRING]))
request = [feature(c, description=f"Request field {c}, sent with the payment",
                   source=request_source, function=ColumnSelection(column=c))
           for c in fc.REQUEST]

# COMMAND ----------
# MAGIC %md ## Preview with `compute_features` (no persistence, no lineage)

# COMMAND ----------
names = [f.full_name.split(".")[-1] for f in batch]
assert names == fc.BATCH, names
preview = fe.compute_features(features=batch[:3])          # one source table per preview call
display(preview.limit(10))
print(f"Registered {len(batch)} batch and {len(request)} request Feature Views in {catalog}.{schema}")
