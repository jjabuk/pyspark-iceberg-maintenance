"""One-shot, idempotent Polaris setup: the `lakehouse` catalog on Garage (`make up`).

The bootstrap creates only the realm and its root principal. This creates the catalog Sail
writes to and DuckDB reads from, through the management API:

  - storage: the bucket in Garage, tables under s3://<bucket>/tables/;
  - `stsUnavailable`: Garage has no STS, so Polaris vends no credentials and every client
    signs with its own S3 key;
  - `drop-with-purge`: lets `DROP TABLE ... PURGE` through; Polaris then deletes the table's
    files itself, in the background;
  - a grant that lets the catalog_admin role create and change tables. Polaris gives that
    role to the root principal's role when the catalog is created.

Standard library only; the settings come from the environment (.env, through the Makefile).
"""

import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

CATALOG_URI = os.environ["POLARIS_URI"]
MANAGEMENT = CATALOG_URI.rsplit("/catalog", 1)[0] + "/management/v1"
CATALOG = "lakehouse"
LOCATION = f"s3://{os.environ['S3_BUCKET']}/tables/"
PROPERTIES = {"default-base-location": LOCATION, "polaris.config.drop-with-purge.enabled": "true"}
# Polaris reaches Garage inside the compose network.
S3_ENDPOINT = f"http://garage:{os.environ['S3_PORT']}"


def call(method: str, url: str, body=None, headers: dict | None = None) -> dict:
    data = json.dumps(body).encode() if isinstance(body, dict) else body
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        sys.exit(f"{method} {url} failed: {exc.code} {exc.read().decode()}")
    return json.loads(raw) if raw else {}


def token() -> str:
    """OAuth2 client credentials: the root principal, with all its principal roles."""
    user = f"{os.environ['POLARIS_CLIENT_ID']}:{os.environ['POLARIS_CLIENT_SECRET']}"
    form = {"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"}
    return call(
        "POST",
        f"{CATALOG_URI}/v1/oauth/tokens",
        urllib.parse.urlencode(form).encode(),
        {"Authorization": "Basic " + base64.b64encode(user.encode()).decode()},
    )["access_token"]


def main() -> None:
    headers = {"Authorization": f"Bearer {token()}", "Content-Type": "application/json"}
    catalogs = call("GET", f"{MANAGEMENT}/catalogs", headers=headers)["catalogs"]
    if CATALOG in [c["name"] for c in catalogs]:
        print(f"Polaris catalog '{CATALOG}' exists.")
    else:
        storage = {
            "storageType": "S3",
            "allowedLocations": [LOCATION],
            "endpoint": S3_ENDPOINT,
            "endpointInternal": S3_ENDPOINT,
            "pathStyleAccess": True,
            "stsUnavailable": True,
            "region": os.environ["S3_REGION"],
        }
        catalog = {"name": CATALOG, "type": "INTERNAL", "properties": PROPERTIES}
        body = {"catalog": catalog | {"storageConfigInfo": storage}}
        call("POST", f"{MANAGEMENT}/catalogs", body, headers)
        print(f"Polaris catalog '{CATALOG}' created at {LOCATION}.")
    # PUT of a grant that exists is a no-op.
    call(
        "PUT",
        f"{MANAGEMENT}/catalogs/{CATALOG}/catalog-roles/catalog_admin/grants",
        {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"},
        headers,
    )
    print("catalog_admin may manage its tables.")


if __name__ == "__main__":
    main()
