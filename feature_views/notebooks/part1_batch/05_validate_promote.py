# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 · Validate `@Challenger`, promote to `@Champion`
# MAGIC Automated quality gates. Every result is written as a tag on the model version, so the decision is
# MAGIC auditable in Unity Catalog.
# MAGIC
# MAGIC | Gate | Pass condition |
# MAGIC |---|---|
# MAGIC | Description | the model version has a meaningful description |
# MAGIC | Thresholds | `t_step_up` and `t_decline` present and ordered |
# MAGIC | Scoring smoke test | 200 recent payments scored point-in-time: probability in [0, 1], decision valid |
# MAGIC | Business value | dollars saved > 0 and within 5% of the current Champion |
# MAGIC | Ranking quality | PR-AUC not more than 5% below the current Champion |
# MAGIC
# MAGIC On pass the old Champion keeps `@Champion_Previous` (the rollback target) and the Challenger becomes
# MAGIC `@Champion`. On fail the notebook raises, so the job stops before deploying.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0" "lightgbm>=4.3,<5" "xgboost>=2.1,<4" "mlflow>=3,<4"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys, time
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("model_name", fc.MODEL_PART1)
dbutils.widgets.text("pr_auc_tolerance", "0.05")
dbutils.widgets.text("business_value_tolerance", "0.05")
MODEL = f"{catalog}.{schema}.{dbutils.widgets.get('model_name').strip()}"
TOL = float(dbutils.widgets.get("pr_auc_tolerance"))
BIZ_TOL = float(dbutils.widgets.get("business_value_tolerance"))

import mlflow
from mlflow.tracking import MlflowClient
from databricks.feature_engineering import FeatureEngineeringClient
mlflow.set_registry_uri("databricks-uc")
client = MlflowClient(registry_uri="databricks-uc")
fe = FeatureEngineeringClient()

challenger = client.get_model_version_by_alias(MODEL, "Challenger")
try:
    champion = client.get_model_version_by_alias(MODEL, "Champion")
except Exception:
    champion = None
print(f"Challenger v{challenger.version}; Champion {'v' + champion.version if champion else 'none'}")


def tag(mv, key, default=None):
    return mv.tags.get(key, default)

# COMMAND ----------
# MAGIC %md ## Gates

# COMMAND ----------
results = {}
results["description"] = len(challenger.description or "") >= 40

t_step, t_decline = float(tag(challenger, "t_step_up", "nan")), float(tag(challenger, "t_decline", "nan"))
results["thresholds"] = 0.0 <= t_step <= t_decline <= 1.0

# Scoring smoke test through the same point-in-time feature path as training (works for streaming
# models too, which fe.score_batch cannot score).
try:
    streaming = tag(challenger, "include_streaming") == "true"
    recent = (spark.table(f"`{catalog}`.`{schema}`.{fc.LABELS}").orderBy("event_time", ascending=False)
              .limit(200).select("txn_id"))
    sample = fc.label_frame(spark, catalog, schema).join(recent, "txn_id")
    scored, _ = fc.score_with_features(fe, spark, catalog, schema, tag(challenger, "raw_model_uri"),
                                       streaming, sample)
    probs, decisions = scored.fraud_probability, scored.decision
    results["scoring_smoke_test"] = (len(scored) == 200 and bool(((probs >= 0) & (probs <= 1)).all())
                                     and set(decisions) <= set(fc.DECISIONS))
    print(scored.decision.value_counts().to_dict())
except Exception as e:
    print("scoring smoke test failed:", repr(e)[:500])
    results["scoring_smoke_test"] = False

saved = float(tag(challenger, "valid_dollars_saved", "0"))
pr_auc = float(tag(challenger, "valid_pr_auc", "0"))
comparable = (champion is not None and champion.version != challenger.version
              and tag(champion, "feature_set") == tag(challenger, "feature_set")
              and tag(champion, "data_version") == tag(challenger, "data_version"))
if champion is not None and not comparable:
    print(f"Champion v{champion.version} used a different feature set or data: the Challenger is a new baseline.")
if comparable:
    # Same holdout in both runs, so the tags compare. Reject material regressions, not search variance.
    results["business_value"] = saved > 0 and saved >= float(tag(champion, "valid_dollars_saved", "0")) * (1 - BIZ_TOL)
    results["ranking_quality"] = pr_auc >= float(tag(champion, "valid_pr_auc", "0")) * (1 - TOL)
else:
    results["business_value"] = saved > 0
    results["ranking_quality"] = pr_auc > 0

for gate, ok in results.items():
    print(f"{gate:<22} {'PASS' if ok else 'FAIL'}")
    client.set_model_version_tag(MODEL, challenger.version, f"gate_{gate}", "pass" if ok else "fail")

# COMMAND ----------
# MAGIC %md ## Promote

# COMMAND ----------
if not all(results.values()):
    client.set_model_version_tag(MODEL, challenger.version, "validation_status", "invalid")
    raise RuntimeError(f"Challenger v{challenger.version} failed gates: {[g for g, ok in results.items() if not ok]}")

if champion is not None and champion.version != challenger.version:
    client.set_registered_model_alias(MODEL, "Champion_Previous", champion.version)
client.set_registered_model_alias(MODEL, "Champion", challenger.version)
client.set_model_version_tag(MODEL, challenger.version, "validation_status", "valid")
client.set_model_version_tag(MODEL, challenger.version, "promoted_at_epoch_s", str(int(time.time())))
dbutils.jobs.taskValues.set("champion_version", int(challenger.version))
print(f"Promoted v{challenger.version} to @Champion"
      + (f" (v{champion.version} kept as @Champion_Previous)" if champion and champion.version != challenger.version else ""))
