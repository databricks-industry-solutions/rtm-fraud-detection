"""Build the Apps API deploy body from `databricks bundle summary -o json` (used by scripts/deploy_app.sh).

`bundle summary` leaves resource references (e.g. ${resources.jobs.<key>.id}) unresolved, so they are substituted from
the summary's own resource ids. Prints the app name; writes the JSON body to the given path.
Usage: python3 scripts/app_deploy_body.py <summary.json> <body.json>
"""
import json
import re
import sys

summary = json.load(open(sys.argv[1]))
app = summary["resources"]["apps"]["fraud_console"]
jobs = summary["resources"].get("jobs", {})
ref = re.compile(r"\$\{resources\.jobs\.([A-Za-z0-9_]+)\.id\}")


def resolve(value: str) -> str:
    return ref.sub(lambda m: str(jobs[m.group(1)]["id"]), value)


env = [{**e, "value": resolve(e["value"])} if isinstance(e.get("value"), str) else e for e in app["config"]["env"]]
unresolved = [e["name"] for e in env if "${" in str(e.get("value", ""))]
if unresolved:
    sys.exit("unresolved references in app env: " + ", ".join(unresolved))
body = {"source_code_path": app["source_code_path"], "mode": "SNAPSHOT",
        "command": app["config"]["command"], "env_vars": env}
json.dump(body, open(sys.argv[2], "w"))
print(app["name"])
