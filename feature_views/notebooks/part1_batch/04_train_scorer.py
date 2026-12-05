# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 · Train the payment fraud scorer
# MAGIC A point-in-time training set over the customer's Feature Views plus the payment's request fields,
# MAGIC then an Optuna search across random forest, LightGBM and XGBoost. The winner is registered in Unity
# MAGIC Catalog as `@Challenger`; notebook 05 decides whether it becomes `@Champion`.
# MAGIC
# MAGIC **Objective: dollars, not accuracy.**
# MAGIC
# MAGIC | Decision | When | Cost on a legit payment | Effect on a fraudulent payment |
# MAGIC |---|---|---|---|
# MAGIC | `APPROVE` | P(fraud) < t_step_up | 0 | loss = amount |
# MAGIC | `STEP_UP` (extra verification) | t_step_up to t_decline | `step_up_friction` | catches `step_up_catch` of it |
# MAGIC | `DECLINE` | P(fraud) >= t_decline | `fp_cost` | blocks it |
# MAGIC
# MAGIC The cost numbers are **placeholders** (widgets); replace them with the bank's own economics. The
# MAGIC model returns `fraud_probability` and `decision`; the two thresholds live inside the model.
# MAGIC
# MAGIC **Split:** out-of-time. Train on the earliest 80% of payments, validate on the latest 20%.
# MAGIC Part 2 re-runs this notebook with `include_streaming=true` to add streaming and on-demand features.

# COMMAND ----------
# MAGIC %pip install "databricks-feature-engineering>=0.18.0" "lightgbm>=4.3,<5" "xgboost>=2.1,<4" optuna "mlflow>=3,<4"
# MAGIC dbutils.library.restartPython()

# COMMAND ----------
import os, sys, time, hashlib
sys.path.append(os.path.abspath("../common"))
import feature_catalog as fc

catalog, schema = fc.schema_from_widgets(dbutils, spark)
dbutils.widgets.text("model_name", fc.MODEL_PART1)
dbutils.widgets.text("n_trials", "20")
dbutils.widgets.text("fp_cost", "4.0")
dbutils.widgets.text("step_up_friction", "0.5")
dbutils.widgets.text("step_up_catch", "0.7")
dbutils.widgets.text("hpo_sample", "300000")
dbutils.widgets.dropdown("include_streaming", "false", ["false", "true"])
MODEL = f"{catalog}.{schema}.{dbutils.widgets.get('model_name').strip()}"
N_TRIALS = int(dbutils.widgets.get("n_trials"))
FP_COST = float(dbutils.widgets.get("fp_cost"))
STEP_UP_FRICTION = float(dbutils.widgets.get("step_up_friction"))
STEP_UP_CATCH = float(dbutils.widgets.get("step_up_catch"))
HPO_SAMPLE = int(dbutils.widgets.get("hpo_sample"))
STREAMING = dbutils.widgets.get("include_streaming") == "true"

import mlflow
import numpy as np
import pandas as pd
from databricks.feature_engineering import FeatureEngineeringClient

mlflow.set_registry_uri("databricks-uc")
fe = FeatureEngineeringClient()
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/fraud-fv-scorer")
print(f"model={MODEL} include_streaming={STREAMING}")

# COMMAND ----------
# MAGIC %md ## Point-in-time training set
# MAGIC Each label row carries `customer_id`, the payment time and the request fields. Every feature is
# MAGIC computed **as of** the payment, so a fraud report that arrived later never leaks into the row.
# MAGIC Streaming features (Part 2) are recomputed from the Stream's ingestion table, so this waits until
# MAGIC the backfilled history is fully ingested.

# COMMAND ----------
NAMES, NUM = fc.model_features(STREAMING)
CAT = fc.CATEGORICAL
features = [fe.get_feature(full_name=f"{catalog}.{schema}.{n}") for n in NAMES]

if STREAMING:
    hist, ingest = f"`{catalog}`.`{schema}`.{fc.HISTORY}", f"`{catalog}`.`{schema}`.{fc.INGEST}"
    expected = spark.table(hist).count()
    deadline = time.time() + 45 * 60
    while True:
        try:
            got = spark.sql(f"""SELECT count(DISTINCT value.txn_id) FROM {ingest}
                                WHERE value.event_time <= (SELECT max(value.event_time) FROM {hist})""").first()[0]
        except Exception:
            got = 0                                  # ingestion table not materialized yet
        print(f"history in the ingestion table: {got:,} / {expected:,}")
        if got >= expected:
            break
        if time.time() > deadline:
            raise TimeoutError(f"only {got:,}/{expected:,} history events ingested; run notebook 07 mode=replay")
        time.sleep(30)

labels = fc.label_frame(spark, catalog, schema)
NON_MODEL = ["txn_id", fc.ENTITY, fc.TS, fc.TS_REPORTS, "payment_time"]
ts_full = fe.create_training_set(df=labels, features=features, label=fc.LABEL)

tdf = ts_full.load_df().toPandas().sort_values("payment_time").reset_index(drop=True)
patterns = (spark.table(f"`{catalog}`.`{schema}`.{fc.TRANSACTIONS}").where("is_fraud = 1")
            .select("txn_id", "fraud_pattern").toPandas())
tdf = tdf.merge(patterns, on="txn_id", how="left")
tdf = fc.prepare_matrix(tdf, NUM, CAT)
print(f"rows={len(tdf):,} fraud_rate={tdf.is_fraud.mean():.4f}")

cut = int(len(tdf) * 0.8)
train, valid = tdf.iloc[:cut], tdf.iloc[cut:]
print(f"train={len(train):,} (fraud {train.is_fraud.mean():.4f})  valid={len(valid):,} (fraud {valid.is_fraud.mean():.4f})")
display(pd.DataFrame({"null_share": tdf[NUM].isna().mean().round(3)}).T)

# COMMAND ----------
# MAGIC %md ## Dollar cost of the APPROVE / STEP_UP / DECLINE policy

# COMMAND ----------
def policy_cost(p, y, amount, t_step, t_decline):
    """Dollars lost on a set of payments: missed fraud costs its amount, friction costs per legit customer."""
    approve, decline = p < t_step, p >= t_decline
    step = ~approve & ~decline
    bad, good = y == 1, y == 0
    return float(
        (amount * (approve & bad)).sum()
        + (amount * (1 - STEP_UP_CATCH) * (step & bad)).sum()
        + STEP_UP_FRICTION * (step & good).sum()
        + FP_COST * (decline & good).sum())


GRID = np.unique(np.concatenate([np.linspace(0.01, 0.2, 20), np.linspace(0.2, 0.95, 16)]))


def best_thresholds(p, y, amount):
    best = (np.inf, 1.0, 1.0)
    for i, a in enumerate(GRID):
        for b in GRID[i:]:
            c = policy_cost(p, y, amount, a, b)
            if c < best[0]:
                best = (c, float(a), float(b))
    return best

# COMMAND ----------
# MAGIC %md ## Model families and Optuna search
# MAGIC Missing aggregates (a customer with no recent payments) are neutral zeros: for counts, null means
# MAGIC "nothing recent". `predict` returns `fraud_probability` and `decision` with the tuned thresholds.

# COMMAND ----------
import optuna
from sklearn.pipeline import Pipeline
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import roc_auc_score, average_precision_score
from lightgbm import LGBMClassifier
from xgboost import XGBClassifier


def sanitize_numeric(values):
    """Absent online aggregates arrive as null or NaN; treat them as zero activity."""
    if hasattr(values, "replace"):
        return values.replace([np.inf, -np.inf], np.nan).fillna(0.0).astype(float)
    return np.nan_to_num(np.asarray(values, dtype=float), nan=0.0, posinf=0.0, neginf=0.0)


def as_text(values):
    """Request strings: same coercion online as in training."""
    if hasattr(values, "astype"):
        return values.astype(str)
    return np.asarray(values).astype(str)


class FraudPolicyModel(Pipeline):
    """sklearn pipeline whose predict() returns fraud_probability and the APPROVE / STEP_UP / DECLINE decision."""
    t_step_up = 0.5
    t_decline = 0.9

    def fraud_probability(self, X):
        return self.predict_proba(X)[:, 1]

    def predict(self, X, **kwargs):
        p = self.fraud_probability(X)
        decision = np.where(p >= self.t_decline, "DECLINE", np.where(p >= self.t_step_up, "STEP_UP", "APPROVE"))
        return pd.DataFrame({"fraud_probability": p.astype(float), "decision": decision})


def build(params):
    pre = ColumnTransformer(
        [("num", FunctionTransformer(sanitize_numeric, feature_names_out="one-to-one"), NUM),
         ("cat", Pipeline([("text", FunctionTransformer(as_text, feature_names_out="one-to-one")),
                           ("onehot", OneHotEncoder(handle_unknown="ignore", min_frequency=20))]), CAT)],
        remainder="drop")
    pos_w = float((train.is_fraud == 0).sum() / max(1, (train.is_fraud == 1).sum()))
    kind = params["kind"]
    if kind == "random_forest":
        clf = RandomForestClassifier(n_estimators=params["n_estimators"], max_depth=params["max_depth"],
                                     min_samples_leaf=params["min_leaf"], max_features="sqrt",
                                     class_weight="balanced_subsample", n_jobs=-1, random_state=2026)
    elif kind == "lightgbm":
        clf = LGBMClassifier(n_estimators=params["n_estimators"], learning_rate=params["lr"],
                             num_leaves=params["num_leaves"], min_child_samples=params["min_child"],
                             subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
                             scale_pos_weight=pos_w ** params["pos_w_pow"], random_state=2026, verbose=-1)
    else:
        clf = XGBClassifier(n_estimators=params["n_estimators"], learning_rate=params["lr"],
                            max_depth=params["max_depth"], subsample=0.8, colsample_bytree=0.8,
                            scale_pos_weight=pos_w ** params["pos_w_pow"], tree_method="hist",
                            eval_metric="aucpr", random_state=2026)
    return FraudPolicyModel([("pre", pre), ("clf", clf)])


hpo = train.sample(n=min(len(train), HPO_SAMPLE), random_state=2026)
Xh, yh = hpo[NUM + CAT], hpo.is_fraud.values
Xv, yv, av = valid[NUM + CAT], valid.is_fraud.values, valid.amount.values


def objective(trial):
    kind = trial.suggest_categorical("kind", ["random_forest", "lightgbm", "xgboost"])
    params = {"kind": kind}
    if kind == "random_forest":
        params["n_estimators"] = trial.suggest_int("n_estimators", 100, 250, step=50)
        params["max_depth"] = trial.suggest_int("max_depth", 6, 14)
        params["min_leaf"] = trial.suggest_int("min_leaf", 5, 200, log=True)
    else:
        params["n_estimators"] = trial.suggest_int("n_estimators", 150, 600, step=50)
        params["lr"] = trial.suggest_float("lr", 0.02, 0.2, log=True)
        params["pos_w_pow"] = trial.suggest_float("pos_w_pow", 0.0, 1.0)
        if kind == "lightgbm":
            params["num_leaves"] = trial.suggest_int("num_leaves", 15, 127, log=True)
            params["min_child"] = trial.suggest_int("min_child", 20, 400, log=True)
        else:
            params["max_depth"] = trial.suggest_int("max_depth", 3, 9)
    with mlflow.start_run(nested=True, run_name=f"trial_{trial.number}_{kind}"):
        m = build(params).fit(Xh, yh)
        p = m.fraud_probability(Xv)
        cost, _, _ = best_thresholds(p, yv, av)
        mlflow.log_params(params)
        mlflow.log_metrics({"valid_dollar_loss": cost, "valid_pr_auc": average_precision_score(yv, p),
                            "valid_roc_auc": roc_auc_score(yv, p)})
    return cost


with mlflow.start_run(run_name="fraud_scorer_hpo" + ("_realtime" if STREAMING else "")) as parent:
    study = optuna.create_study(direction="minimize", sampler=optuna.samplers.TPESampler(seed=2026))
    study.optimize(objective, n_trials=N_TRIALS)
    best = dict(study.best_params)
    print("best:", best, "valid dollar loss:", round(study.best_value, 2))

    # Refit the winner on the full training window and store the tuned thresholds in the model.
    model = build(best).fit(train[NUM + CAT], train.is_fraud.values)
    p = model.fraud_probability(Xv)
    cost, t_step, t_decline = best_thresholds(p, yv, av)
    model.t_step_up, model.t_decline = t_step, t_decline
    baseline = policy_cost(np.zeros_like(p), yv, av, 1.0, 1.0)          # approve everything
    metrics = {
        "valid_roc_auc": roc_auc_score(yv, p), "valid_pr_auc": average_precision_score(yv, p),
        "valid_dollar_loss": cost, "valid_dollar_loss_approve_all": baseline,
        "valid_dollars_saved": baseline - cost, "valid_savings_pct": (baseline - cost) / max(baseline, 1e-9),
        "t_step_up": t_step, "t_decline": t_decline,
        "valid_decline_rate": float((p >= t_decline).mean()),
        "valid_step_up_rate": float(((p >= t_step) & (p < t_decline)).mean()),
    }
    flagged = p >= t_step
    for pattern in ["card_testing", "account_takeover", "amount_spike"]:
        mask = (valid.fraud_pattern == pattern).values
        if mask.any():
            metrics[f"valid_recall_{pattern}"] = float(flagged[mask].mean())
    mlflow.log_params({f"best_{k}": v for k, v in best.items()})
    mlflow.log_params({"fp_cost": FP_COST, "step_up_friction": STEP_UP_FRICTION,
                       "step_up_catch": STEP_UP_CATCH, "include_streaming": STREAMING})
    mlflow.log_metrics(metrics)
    for k, v in metrics.items():
        print(f"{k:<34} {v:,.4f}")

# COMMAND ----------
# MAGIC %md ## Lineage inputs and a plain scoring artifact
# MAGIC Dataset inputs must exist on the run before the model is registered, or Catalog Explorer shows no
# MAGIC table -> model lineage. The plain sklearn copy (`raw_model`) is what notebooks 05 and 11 use for
# MAGIC point-in-time batch scoring: `fe.score_batch` does not support models with streaming features.

# COMMAND ----------
import sklearn, lightgbm, xgboost
numpy_range = "numpy>=1.26,<2" if int(np.__version__.split(".")[0]) < 2 else "numpy>=2.0,<3"
pip_requirements = [
    f"mlflow=={mlflow.__version__}",
    f"scikit-learn=={sklearn.__version__}",
    f"lightgbm=={lightgbm.__version__}",
    f"xgboost=={xgboost.__version__}",
    numpy_range,                 # a model pickled under numpy 2 does not unpickle under numpy 1
    "pandas>=2.1,<3",
    "cloudpickle",
]
print(pip_requirements)

with mlflow.start_run(run_id=parent.info.run_id):
    lineage = [(fc.LABELS, "training_labels"), (fc.TRANSACTIONS, "training_features"),
               (fc.FRAUD_REPORTS, "training_features")]
    if STREAMING:
        lineage.append((fc.INGEST, "training_stream"))
    for table, context in lineage:
        fq = f"{catalog}.{schema}.{table}"
        version = str(spark.sql(f"DESCRIBE HISTORY {fq}").selectExpr("max(version) v").first().v)
        mlflow.log_input(mlflow.data.from_spark(spark.table(fq), table_name=fq, name=fq, version=version),
                         context=context)
    raw = mlflow.sklearn.log_model(model, name="raw_model", pip_requirements=pip_requirements,
                                   serialization_format="cloudpickle")

# COMMAND ----------
# MAGIC %md ## Log with feature lineage, register as `@Challenger`
# MAGIC `fe.log_model(training_set=...)` records which features to look up online, by `customer_id`, and
# MAGIC which arrive in the request. `databricks-feature-engineering` is deliberately absent from
# MAGIC `pip_requirements`: `fe.log_model` adds `databricks-feature-lookup`, and the two conflict.

# COMMAND ----------
# >>> how:training_set
# The served model needs only customer_id + request fields; everything else is looked up or computed.
ts_serve = fe.create_training_set(
    df=labels,
    features=features,                 # Feature View objects, not FeatureLookup
    label="is_fraud",
    exclude_columns=NON_MODEL,         # txn_id, customer_id, timestamps: keys, not model inputs
)

with mlflow.start_run(run_id=parent.info.run_id):
    fe.log_model(
        model=model,                   # predict() -> fraud_probability, decision
        artifact_path="model",
        flavor=mlflow.sklearn,
        training_set=ts_serve,
        registered_model_name=MODEL,
        pip_requirements=pip_requirements,   # exact pins; never databricks-feature-engineering
        serialization_format="cloudpickle",
    )
# <<< how:training_set

# COMMAND ----------
from mlflow.tracking import MlflowClient
client = MlflowClient(registry_uri="databricks-uc")
mv = max(client.search_model_versions(f"name='{MODEL}'"), key=lambda v: int(v.version))
client.update_model_version(MODEL, mv.version, description=(
    f"Lakeshore Bank payment fraud scorer ({best['kind']}). Returns fraud_probability and decision "
    f"(APPROVE / STEP_UP / DECLINE) per payment. Features: {len(NAMES)} incl. "
    f"{'batch, streaming, on-demand and request' if STREAMING else 'batch and request'} fields. "
    f"Valid savings {metrics['valid_savings_pct']:.1%} vs approve-all; "
    f"thresholds step_up={t_step:.3f} decline={t_decline:.3f}."))
for k in ["t_step_up", "t_decline", "valid_dollars_saved", "valid_dollar_loss", "valid_pr_auc", "valid_roc_auc"]:
    client.set_model_version_tag(MODEL, mv.version, k, f"{metrics[k]:.6f}")
client.set_model_version_tag(MODEL, mv.version, "include_streaming", str(STREAMING).lower())
client.set_model_version_tag(MODEL, mv.version, "raw_model_uri", raw.model_uri)
# Feature-set fingerprint and data version: notebook 05 only compares like with like.
client.set_model_version_tag(MODEL, mv.version, "feature_set",
                             hashlib.sha1(",".join(sorted(NAMES)).encode()).hexdigest()[:12])
client.set_model_version_tag(MODEL, mv.version, "data_version",
                             f"{len(tdf)}@{tdf.payment_time.max():%Y%m%d%H%M%S}")
client.set_model_version_tag(MODEL, mv.version, "best_run_id", parent.info.run_id)
client.set_registered_model_alias(MODEL, "Challenger", mv.version)
dbutils.jobs.taskValues.set("challenger_version", int(mv.version))
print(f"Registered {MODEL} v{mv.version} as @Challenger")
