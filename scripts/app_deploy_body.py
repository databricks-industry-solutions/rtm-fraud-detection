"""Build the Apps API deploy body from `databricks bundle summary -o json` (used by scripts/deploy_app.sh).

`bundle summary` leaves resource references (e.g. ${resources.jobs.<key>.id}) unresolved, so they are substituted from
the summary's own resource ids. Prints the app name; writes the JSON body to the given path.
Usage: python3 scripts/app_deploy_body.py <summary.json> <body.json>
"""
import json
import re
import sys
from pathlib import Path

summary = json.loads(Path(sys.argv[1]).read_text())
apps = summary["resources"].get("apps", {})
if len(apps) != 1:
    sys.exit(f"expected exactly one app in the bundle, found: {list(apps)}")
app = next(iter(apps.values()))
jobs = summary["resources"].get("jobs", {})
ref = re.compile(r"\$\{resources\.jobs\.([A-Za-z0-9_]+)\.id\}")


def resolve(value: str) -> str:
    return ref.sub(lambda m: str(jobs[m.group(1)]["id"]), value)


env = [{**e, "value": resolve(e["value"])} if isinstance(e.get("value"), str) else e for e in app["config"]["env"]]
# The Apps API rejects an empty value; an optional variable left blank (e.g. warehouse_id) means "not set".
env = [e for e in env if e.get("value") or e.get("value_from")]  # also drops entries the summary left without a value
unresolved = [e["name"] for e in env if "${" in str(e.get("value", ""))]
if unresolved:
    sys.exit("unresolved references in app env: " + ", ".join(unresolved))
body = {"source_code_path": app["source_code_path"], "mode": "SNAPSHOT",
        "command": app["config"]["command"], "env_vars": env}
Path(sys.argv[2]).write_text(json.dumps(body))
print(app["name"])
