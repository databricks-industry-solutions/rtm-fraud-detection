# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Part 2 · 08b · On-demand fraud signals with `CustomUDF`
# MAGIC Three features combine the customer's stored behavior with the payment being scored. They are
# MAGIC never materialized: Model Serving runs a Unity Catalog Python function on every request, and training
# MAGIC runs the same function point-in-time, so there is no training/serving skew.
# MAGIC
# MAGIC | Feature | Inputs | Value |
# MAGIC |---|---|---|
# MAGIC | `amount_deviation` | `amount`, 30-day avg, stddev and count | (amount - avg_30d) / stddev_30d; 0 when history is insufficient |
# MAGIC | `has_amount_history` | 30-day count and stddev | 1 when count_30d >= 5 and stddev > 0, else 0 |
# MAGIC | `is_cross_border` | `origin_country`, `dest_country` | 1 when they differ |
# MAGIC
# MAGIC All three use `FeatureViewSource`, which binds each UDF parameter to an upstream feature by full
# MAGIC name (stored streaming features or request fields). Limits: at most five UDF calls per query,
# MAGIC including the training query, and scalar outputs only.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)
FQ = f"{catalog}.{schema}"

from databricks.feature_engineering import FeatureEngineeringClient
from databricks.feature_engineering.entities import CustomUDF, FeatureViewSource
fe = FeatureEngineeringClient()

# COMMAND ----------
# MAGIC %md ## Unity Catalog Python functions
# MAGIC Pure Python, so serving needs no extra packages. Inputs can be NULL offline and NaN online (a new
# MAGIC customer has no history yet); both are handled. `IF NOT EXISTS`, never `OR REPLACE`: a CustomUDF
# MAGIC feature is bound to the function object, and replacing the function orphans the feature. Parameter
# MAGIC types match the bound features exactly: Count is BIGINT, Avg / StddevPop and request amounts DOUBLE.

# COMMAND ----------
# >>> how:udf
spark.sql(f"""
CREATE FUNCTION IF NOT EXISTS {FQ}.udf_amount_deviation(
  amount DOUBLE, avg_30d DOUBLE, stddev_30d DOUBLE, count_30d BIGINT)
RETURNS DOUBLE LANGUAGE PYTHON
COMMENT 'How many standard deviations this payment is above the customer 30-day average; 0 without history'
AS $$
def ok(x):
    return x is not None and x == x          # rejects NULL and NaN
if not (ok(amount) and ok(avg_30d) and ok(stddev_30d) and ok(count_30d)):
    return 0.0
if count_30d < 5 or stddev_30d <= 0:
    return 0.0
return float((amount - avg_30d) / stddev_30d)
$$""")

up = {n: fe.get_feature(full_name=f"{FQ}.{n}")
      for n in ["amount", "customer_avg_amount_30d", "customer_stddev_amount_30d", "customer_txn_count_30d"]}
amount_deviation = fc.get_or_create_feature(
    fe, catalog, schema, "amount_deviation",
    description="Request-time deviation of the amount from the customer 30-day baseline",
    source=FeatureViewSource(features=list(up.values())),
    function=CustomUDF(f"{FQ}.udf_amount_deviation", input_bindings={
        "amount": up["amount"].full_name,
        "avg_30d": up["customer_avg_amount_30d"].full_name,
        "stddev_30d": up["customer_stddev_amount_30d"].full_name,
        "count_30d": up["customer_txn_count_30d"].full_name}))
# <<< how:udf

# COMMAND ----------
spark.sql(f"""
CREATE FUNCTION IF NOT EXISTS {FQ}.udf_has_amount_history(count_30d BIGINT, stddev_30d DOUBLE)
RETURNS DOUBLE LANGUAGE PYTHON
COMMENT '1 when the customer has at least 5 payments and a non-zero spread over 30 days'
AS $$
if count_30d is None or stddev_30d is None or stddev_30d != stddev_30d:
    return 0.0
return 1.0 if count_30d >= 5 and stddev_30d > 0 else 0.0
$$""")
spark.sql(f"""
CREATE FUNCTION IF NOT EXISTS {FQ}.udf_is_cross_border(origin_country STRING, dest_country STRING)
RETURNS DOUBLE LANGUAGE PYTHON
COMMENT '1 when the payment leaves the country it originates in'
AS $$
if not origin_country or not dest_country:
    return 0.0
return 1.0 if origin_country != dest_country else 0.0
$$""")

has_history = fc.get_or_create_feature(
    fe, catalog, schema, "has_amount_history",
    description="Request-time flag: enough 30-day history to trust amount_deviation",
    source=FeatureViewSource(features=[up["customer_txn_count_30d"], up["customer_stddev_amount_30d"]]),
    function=CustomUDF(f"{FQ}.udf_has_amount_history", input_bindings={
        "count_30d": up["customer_txn_count_30d"].full_name,
        "stddev_30d": up["customer_stddev_amount_30d"].full_name}))

origin, dest = fe.get_feature(full_name=f"{FQ}.origin_country"), fe.get_feature(full_name=f"{FQ}.dest_country")
cross_border = fc.get_or_create_feature(
    fe, catalog, schema, "is_cross_border",
    description="Request-time flag: origin and destination countries differ",
    source=FeatureViewSource(features=[origin, dest]),
    function=CustomUDF(f"{FQ}.udf_is_cross_border", input_bindings={
        "origin_country": origin.full_name, "dest_country": dest.full_name}))

# COMMAND ----------
# MAGIC %md ## Check the functions

# COMMAND ----------
display(spark.sql(f"""SELECT {FQ}.udf_amount_deviation(2400.0, 80.0, 40.0, 30) AS spike,
                             {FQ}.udf_amount_deviation(95.0, 80.0, 40.0, 30) AS normal,
                             {FQ}.udf_amount_deviation(2400.0, NULL, NULL, NULL) AS new_customer,
                             {FQ}.udf_has_amount_history(3, 12.0) AS thin_history,
                             {FQ}.udf_is_cross_border('US', 'NG') AS cross_border"""))
names = [f.full_name.split(".")[-1] for f in (amount_deviation, has_history, cross_border)]
assert names == fc.UDF, names
print("CustomUDF features:", names)
