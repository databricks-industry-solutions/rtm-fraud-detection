"""Grant the fraud console's service principal what it needs (run after the first `bundle deploy -t *_console|*_fv`).

    uv run --with "databricks-sdk>=0.70" --with "psycopg[binary]" scripts/grant_app_access.py \
        --profile <profile> --app-name <app> --catalog <catalog> --schema <schema> \
        --kafka-connection <conn> --service-credential <cred> --lakebase-project rtm-fraud --job-id <diy_service_job_id>

Grants (idempotent):
  - CAN_MANAGE_RUN on the DIY scoring service job (Warm up / Turn off)
  - USE CATALOG, USE SCHEMA, SELECT, READ VOLUME on <catalog>.<schema> (the app loads its customer pool from the
    artifacts volume)
  - USE CONNECTION on the Kafka connection and ACCESS on the service credential (the app produces payments)
  - a Postgres role in the DIY Lakebase project with SELECT on rtm_diy (now and for tables the sink creates later)
"""

from __future__ import annotations

import argparse

import psycopg
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import catalog as uc
from databricks.sdk.service.jobs import JobAccessControlRequest, JobPermissionLevel


def main() -> None:
    a = argparse.ArgumentParser()
    a.add_argument("--profile", required=True)
    a.add_argument("--app-name", required=True)
    a.add_argument("--catalog", required=True)
    a.add_argument("--schema", required=True)
    a.add_argument("--kafka-connection", required=True)
    a.add_argument("--service-credential", required=True)
    a.add_argument("--lakebase-project", default="rtm-fraud")
    a.add_argument("--pg-schema", default="rtm_diy")
    a.add_argument("--job-id", type=int, help="DIY scoring service job id (bundle summary)")
    args = a.parse_args()

    w = WorkspaceClient(profile=args.profile)
    sp = w.apps.get(name=args.app_name).service_principal_client_id
    print(f"app {args.app_name} -> service principal {sp}")

    if args.job_id:
        w.jobs.update_permissions(job_id=str(args.job_id), access_control_list=[JobAccessControlRequest(
            service_principal_name=sp, permission_level=JobPermissionLevel.CAN_MANAGE_RUN)])
        print(f"  CAN_MANAGE_RUN on job {args.job_id}")

    def grant(securable: str, name: str, *privs: uc.Privilege) -> None:
        label = f"{', '.join(p.value for p in privs)} on {securable} {name}"
        try:
            w.grants.update(securable_type=securable, full_name=name,
                            changes=[uc.PermissionsChange(principal=sp, add=list(privs))])
            print(f"  {label}")
        except Exception as e:  # noqa: BLE001  e.g. not the owner of a shared credential
            eff = w.grants.get_effective(securable_type=securable, full_name=name, principal=sp)
            have = {p.privilege.value for a in (eff.privilege_assignments or []) for p in (a.privileges or [])}
            ok = all(p.value in have for p in privs) or "ALL_PRIVILEGES" in have
            print(f"  {'ALREADY EFFECTIVE' if ok else 'FAILED'}: {label} ({type(e).__name__}: {str(e)[:120]})")

    grant("catalog", args.catalog, uc.Privilege.USE_CATALOG)
    # READ VOLUME: the console reads its customer pool from the artifacts volume (no SQL warehouse needed).
    grant("schema", f"{args.catalog}.{args.schema}", uc.Privilege.USE_SCHEMA, uc.Privilege.SELECT, uc.Privilege.READ_VOLUME)
    grant("connection", args.kafka_connection, uc.Privilege.USE_CONNECTION)
    grant("credential", args.service_credential, uc.Privilege.ACCESS)

    branch = f"projects/{args.lakebase_project}/branches/production"
    try:
        role_id = f"app-{args.app_name}"[:63]  # unique per app: both consoles can share one Lakebase project
        w.api_client.do("POST", f"/api/2.0/postgres/{branch}/roles", query={"role_id": role_id},
                        body={"spec": {"identity_type": "SERVICE_PRINCIPAL", "postgres_role": sp,
                                       "auth_method": "LAKEBASE_OAUTH_V1"}})
        print(f"  Postgres role {sp} created in {branch}")
    except Exception as e:
        if "exist" not in str(e).lower():
            raise
        print(f"  Postgres role {sp} already exists in {branch}")

    ep = f"{branch}/endpoints/primary"
    host = w.postgres.get_endpoint(name=ep).status.hosts.host
    token = w.postgres.generate_database_credential(endpoint=ep).token
    me = w.current_user.me().user_name
    with psycopg.connect(host=host, dbname="databricks_postgres", user=me, password=token, sslmode="require",
                         autocommit=True) as c:
        s = args.pg_schema
        for stmt in (f'CREATE SCHEMA IF NOT EXISTS "{s}"',
                     f'GRANT CONNECT ON DATABASE databricks_postgres TO "{sp}"',
                     f'GRANT USAGE ON SCHEMA "{s}" TO "{sp}"',
                     f'GRANT SELECT ON ALL TABLES IN SCHEMA "{s}" TO "{sp}"',
                     # Tables the managed sink creates later (as the job's identity) stay readable by the app.
                     f'ALTER DEFAULT PRIVILEGES IN SCHEMA "{s}" GRANT SELECT ON TABLES TO "{sp}"'):
            c.execute(stmt)
    print(f"  SELECT on {args.pg_schema}.* (current and future tables) in {ep}")


if __name__ == "__main__":
    main()
