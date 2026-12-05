#!/usr/bin/env bash
# Destroy one track's bundle deployment (jobs, pipeline, console app, synced files) and list what the bundle does not
# own, so you can delete it yourself.
#
# Usage: scripts/cleanup.sh <diy|feature_views> -t dev|prod -p <profile> [--var ...]   (add --yes to skip the prompt)
set -euo pipefail

TRACK="${1:?usage: cleanup.sh <diy|feature_views> -t <target> -p <profile> [--var ...] [--yes]}"; shift
REPO="$(cd "$(dirname "$0")/.." && pwd)"
BUNDLE="$REPO/$TRACK"
[[ -f "$BUNDLE/databricks.yml" ]] || { echo "no bundle at $BUNDLE" >&2; exit 1; }

ARGS=(); YES=0
for a in "$@"; do if [[ "$a" == "--yes" ]]; then YES=1; else ARGS+=("$a"); fi; done
cd "$BUNDLE"

echo "Bundle deployment to destroy ($TRACK):"
databricks bundle summary "${ARGS[@]}"

echo
echo "Not owned by the bundle (delete separately if you no longer need them):"
if [[ "$TRACK" == "diy" ]]; then
  echo "  - Lakebase project <lakebase_project> (tables rtm_diy.decisions, customer_state, service_status)"
  echo "  - Unity Catalog: <catalog>.<schema> tables (customers, payment_history, generated_labels), volumes"
  echo "    (checkpoints, artifacts), model <catalog>.<schema>.rtm_fraud_diy_model"
else
  echo "  - Feature Views materializations and their pipelines, the online store <online_store_name>"
  echo "  - Serving endpoints <scorer_online_endpoint>, <scorer_realtime_endpoint>, <feature_serving_endpoint>"
  echo "  - Unity Catalog: <catalog>.<schema> tables, the Stream, models"
fi
echo "  - Kafka topics <kafka_topic> (and DIY decision topics <kafka_topic>-approve|step-up|decline)"
echo

if [[ $YES -ne 1 ]]; then
  read -r -p "Destroy the $TRACK bundle deployment above? (y/N): " reply
  [[ "$reply" =~ ^[Yy]$ ]] || { echo "Cancelled."; exit 0; }
fi
databricks bundle destroy --auto-approve "${ARGS[@]}"
echo "Destroyed the $TRACK bundle deployment."
