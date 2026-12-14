"""Create, assert and query route-optimized serving endpoints (Model Serving and Feature Serving).

Route-optimized endpoints reject PATs and the notebook runtime identity. They accept only an OAuth
token downscoped to the endpoint, minted by a service principal that holds CAN_QUERY. The endpoint
id, data-plane URL and authorization details change when an endpoint is recreated, so they are
re-resolved on every client construction and never cached globally.
"""
import json
import time
from datetime import timedelta

import requests
from databricks.sdk import WorkspaceClient


class RouteOptimizedClient:
    def __init__(self, endpoint_name, client_id, client_secret, w=None):
        self.w = w or WorkspaceClient()
        self.host = self.w.config.host.rstrip("/")
        self.name = endpoint_name
        self.client_id, self.client_secret = client_id, client_secret
        ep = self.w.serving_endpoints.get(endpoint_name)
        if not ep.route_optimized:
            raise RuntimeError(f"{endpoint_name} is not route-optimized")
        qi = ep.data_plane_info.query_info
        self.url = qi.endpoint_url
        self.authz = qi.authorization_details           # used verbatim, never rebuilt
        self._token, self._exp = None, 0.0
        self._session = requests.Session()               # reuse TCP/TLS connections

    def token(self):
        if self._token and time.time() < self._exp - 60:
            return self._token
        r = requests.post(f"{self.host}/oidc/v1/token", auth=(self.client_id, self.client_secret),
                          data={"grant_type": "client_credentials", "scope": "all-apis",
                                "authorization_details": self.authz if isinstance(self.authz, str)
                                else json.dumps(self.authz)},
                          timeout=30)
        if r.status_code != 200:
            raise RuntimeError(f"token mint failed ({r.status_code}): {r.text[:300]}. "
                               "Check the SP holds CAN_QUERY and the compute is serverless "
                               "(an IP access list can block classic egress).")
        body = r.json()
        self._token, self._exp = body["access_token"], time.time() + float(body.get("expires_in", 3600))
        return self._token

    def query(self, records, timeout=30):
        """POST dataframe_records; returns (json, latency_ms). Token minting is excluded from latency."""
        last = None
        for attempt in range(5):
            tok = self.token()
            t0 = time.perf_counter()
            try:
                r = self._session.post(
                    self.url, headers={"Authorization": f"Bearer {tok}"},
                    json={"dataframe_records": records}, timeout=timeout)
            except requests.RequestException as e:
                last = e
                if attempt < 4:
                    time.sleep(min(2 ** attempt, 8))
                    continue
                raise
            ms = (time.perf_counter() - t0) * 1000
            if r.ok:
                return r.json(), ms
            text = r.text[:1000]
            if r.status_code in (401, 403):
                self._token = None
            transient = (r.status_code in (401, 429, 500, 502, 503, 504)
                         or (r.status_code == 400 and "SSL error" in text))
            last = RuntimeError(f"{self.name} query failed ({r.status_code}): {text}")
            if transient and attempt < 4:
                time.sleep(min(2 ** attempt, 8))
                continue
            raise last
        raise last or RuntimeError(f"{self.name} query failed after retries")

    def warm(self, records, attempts=12):
        """First call after scale-to-zero or a config swap can take ~40 s or fail transiently."""
        last = None
        for attempt in range(attempts):
            try:
                return self.query(records, timeout=300)
            except Exception as e:
                last = e
                print(f"warm {self.name} attempt {attempt + 1}/{attempts}: {str(e)[:300]}")
                time.sleep(min(5 * (attempt + 1), 30))
        raise last


def grant_can_query(w, endpoint_name, sp_application_id):
    """Permissions key on the endpoint id, so re-grant after every recreate."""
    from databricks.sdk.service.serving import (
        ServingEndpointAccessControlRequest,
        ServingEndpointPermissionLevel,
    )
    w.serving_endpoints.update_permissions(
        serving_endpoint_id=w.serving_endpoints.get(endpoint_name).id,
        access_control_list=[ServingEndpointAccessControlRequest(
            service_principal_name=sp_application_id,
            permission_level=ServingEndpointPermissionLevel.CAN_QUERY)])


def assert_route_optimized(w, name):
    """Both invariants every endpoint in this accelerator must hold."""
    ep = w.serving_endpoints.get(name)
    assert ep.route_optimized, f"{name} is NOT route-optimized: delete and recreate it"
    entities = list((ep.config.served_entities if ep.config else None) or [])
    assert entities, f"{name} has no served entities"
    assert all(e.scale_to_zero_enabled for e in entities), f"{name} has scale-to-zero disabled"
    return ep


def _same_entity(current, served_entity):
    return (len(current) == 1
            and current[0].entity_name == served_entity.entity_name
            and str(current[0].entity_version or "") == str(served_entity.entity_version or "")
            and current[0].scale_to_zero_enabled == served_entity.scale_to_zero_enabled)


def create_or_update_route_optimized(w, name, served_entity, tags=None, timeout_min=60):
    """Get-or-create a route-optimized endpoint, or roll an existing one to a new served entity.

    route_optimized is creation-time only, so an existing non-optimized endpoint is a hard error
    (delete it and re-run), never silently reused. A concurrent create that raises AlreadyExists
    falls through to the update path.
    """
    from databricks.sdk.errors import ResourceAlreadyExists
    from databricks.sdk.service.serving import EndpointCoreConfigInput, EndpointTag

    def _update():
        ep = w.serving_endpoints.get(name)
        if not ep.route_optimized:
            raise RuntimeError(f"{name} exists WITHOUT route optimization. Delete it and re-run; "
                               "route_optimized cannot be added to an existing endpoint.")
        current = list((ep.config.served_entities if ep.config else None)
                       or (ep.pending_config.served_entities if ep.pending_config else None) or [])
        # Tags are set only at create, so an endpoint created before a tag existed (e.g. RemoveAfter) never gets it.
        # Add the missing keys; keep values already set, such as a later RemoveAfter someone chose by hand.
        have = {t.key for t in (ep.tags or [])}
        missing = [EndpointTag(key=k, value=v) for k, v in (tags or {}).items() if k not in have]
        if missing:
            w.serving_endpoints.patch(name=name, add_tags=missing)
            print(f"{name}: added tags {[t.key for t in missing]}")
        ready = str(ep.state.ready).split(".")[-1] if ep.state else "UNKNOWN"
        if _same_entity(current, served_entity) and ready == "READY":
            print(f"{name}: served entity already current; skipping redundant image rebuild")
        else:
            if ready != "READY":
                print(f"{name}: {ready}, e.g. a scale-from-zero timeout: redeploying")
            w.serving_endpoints.wait_get_serving_endpoint_not_updating(
                name=name, timeout=timedelta(minutes=timeout_min))
            w.serving_endpoints.update_config(name=name, served_entities=[served_entity])

    if name in {e.name for e in w.serving_endpoints.list()}:
        _update()
    else:
        try:
            w.serving_endpoints.create(
                name=name, route_optimized=True,
                config=EndpointCoreConfigInput(name=name, served_entities=[served_entity]),
                tags=[EndpointTag(key=k, value=v) for k, v in (tags or {}).items()])
            print(f"{name}: created (route_optimized=True)")
        except ResourceAlreadyExists:
            _update()
        except Exception as e:
            if not ("already" in str(e).lower() and "exist" in str(e).lower()):
                raise
            _update()
    w.serving_endpoints.wait_get_serving_endpoint_not_updating(name=name, timeout=timedelta(minutes=timeout_min))
    ep = w.serving_endpoints.get(name)
    assert ep.route_optimized, f"{name} created WITHOUT route optimization: delete and recreate"
    ep = assert_route_optimized(w, name)
    ready = str(ep.state.ready).split(".")[-1] if ep.state else "UNKNOWN"
    if ready != "READY":
        raise RuntimeError(f"{name} finished updating but is {ready}; read its SERVED_ENTITY events")
    return ep
