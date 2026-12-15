"""How a table is laid out in files, and which of them a query opens.

Before it opens a data file, Iceberg checks the query's filter against what the metadata
knows about the file: its partition, and per column the smallest and largest value. A file
that cannot hold a matching row is never opened. Sail reports how many files a scan opened
in `EXPLAIN ANALYZE`, which runs the query.

Every column also has a numeric field ID, written into the Parquet files next to the column
name; engines read files by ID. The catalog keeps the table's schema with those IDs.
"""

import base64
import json
import re
import urllib.parse
import urllib.request
from collections.abc import Mapping

from pyspark.sql import SparkSession

from pyspark_iceberg_maintenance.spark import CATALOG


def opened_in_plan(plan: str) -> int:
    """The files every scan of an analyzed plan opened, summed (a join has one scan per
    table)."""
    return sum(int(n) for n in re.findall(r"files_opened=(\d+)", plan))


def files_opened(spark: SparkSession, sql: str) -> int:
    """How many data files `sql` opens on Sail. It runs the query."""
    rows = spark.sql(f"EXPLAIN ANALYZE {sql}").collect()
    return opened_in_plan("\n".join(str(r[0]) for r in rows))


def _token(env: Mapping[str, str]) -> str:
    user = f"{env['POLARIS_CLIENT_ID']}:{env['POLARIS_CLIENT_SECRET']}"
    form = {"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"}
    req = urllib.request.Request(
        f"{env['POLARIS_URI']}/v1/oauth/tokens",
        data=urllib.parse.urlencode(form).encode(),
        headers={"Authorization": "Basic " + base64.b64encode(user.encode()).decode()},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)["access_token"]


def field_ids(env: Mapping[str, str], table: str) -> list[tuple[int, str, str]]:
    """The table's current schema as the catalog stores it: (field ID, name, type)."""
    namespace, name = table.removeprefix(f"{CATALOG}.").split(".")
    req = urllib.request.Request(
        f"{env['POLARIS_URI']}/v1/{CATALOG}/namespaces/{namespace}/tables/{name}",
        headers={"Authorization": f"Bearer {_token(env)}"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        metadata = json.load(resp)["metadata"]
    (schema,) = [s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"]]
    return [(f["id"], f["name"], f["type"]) for f in schema["fields"]]
