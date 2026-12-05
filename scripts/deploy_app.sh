#!/usr/bin/env bash
# Build and deploy a track's console app with the command and environment from its bundle resource.
#
# `databricks bundle run <app>` can create a deployment with no command and no env vars (seen with CLI 1.27), and the
# app then exits with "Warehouse ID not found". This script reads the resolved app config from `bundle summary` and
# passes it to the Apps API explicitly.
#
# Usage: scripts/deploy_app.sh <diy|feature_views> -t dev|prod -p <profile> --var warehouse_id=<id> [--var ...]
set -euo pipefail

TRACK="${1:?usage: deploy_app.sh <diy|feature_views> -t <target> -p <profile> [--var ...]}"; shift
ARGS=("$@")
REPO="$(cd "$(dirname "$0")/.." && pwd)"
BUNDLE="$REPO/$TRACK"
[[ -f "$BUNDLE/databricks.yml" && -d "$BUNDLE/app" ]] || { echo "no bundle with an app at $BUNDLE" >&2; exit 1; }
cd "$BUNDLE"

echo "Building the $TRACK app..."
(cd app && npm ci --silent --include=dev && npm run build:server && npm run build:client)

echo "Syncing bundle files..."
databricks bundle deploy "${ARGS[@]}"

SUMMARY="$(mktemp)"; BODY="$(mktemp)"
trap 'rm -f "$SUMMARY" "$BODY"' EXIT
databricks bundle summary -o json "${ARGS[@]}" > "$SUMMARY"

APP_NAME="$(python3 "$REPO/scripts/app_deploy_body.py" "$SUMMARY" "$BODY")"

PROFILE_ARGS=()
for ((i = 0; i < ${#ARGS[@]}; i++)); do
  if [[ "${ARGS[i]}" == "-p" || "${ARGS[i]}" == "--profile" ]]; then PROFILE_ARGS=(--profile "${ARGS[i+1]}"); fi
done

COMPUTE="$(cd /tmp && databricks apps get "$APP_NAME" -o json "${PROFILE_ARGS[@]}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["compute_status"]["state"])')"
if [[ "$COMPUTE" != "ACTIVE" ]]; then
  # A stopped app rejects deployments ("Start the app compute to deploy the app").
  echo "App compute is ${COMPUTE}; starting it (2 to 5 min)..."
  (cd /tmp && databricks apps start "$APP_NAME" "${PROFILE_ARGS[@]}" > /dev/null)
fi

# `apps start` redeploys the previous snapshot; a new deploy is rejected until that finishes.
for _ in $(seq 1 60); do
  PENDING="$(cd /tmp && databricks apps get "$APP_NAME" -o json "${PROFILE_ARGS[@]}" \
    | python3 -c 'import json,sys; a=json.load(sys.stdin); print(" ".join(((a.get(k) or {}).get("status") or {}).get("state","") for k in ("pending_deployment","active_deployment")))')"
  [[ "$PENDING" != *IN_PROGRESS* ]] && break
  echo "Waiting for the pending deployment to finish..."; sleep 10
done

echo "Deploying app ${APP_NAME}..."
# Run outside the bundle folder: inside it, `apps deploy` switches to bundle mode and ignores --json.
(cd /tmp && databricks apps deploy "$APP_NAME" --json @"$BODY" "${PROFILE_ARGS[@]}")
