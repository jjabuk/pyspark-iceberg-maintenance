"""DuckDB attached to the Polaris catalog: a second engine that reads what Sail wrote."""

from collections.abc import Mapping

import duckdb


def lakehouse_duckdb(env: Mapping[str, str]) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB with the catalog attached as `lakehouse`, read-only.

    It signs S3 requests with its own key (Garage has no STS, so Polaris vends none), against
    Garage's port on the host.
    """
    con = duckdb.connect()
    con.execute("INSTALL iceberg; INSTALL httpfs; LOAD iceberg; LOAD httpfs;")
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"""CREATE SECRET garage (
        TYPE s3, KEY_ID '{env["S3_ACCESS_KEY_ID"]}', SECRET '{env["S3_SECRET_ACCESS_KEY"]}',
        ENDPOINT 'localhost:{env["S3_PORT"]}', URL_STYLE 'path', USE_SSL false,
        REGION '{env["S3_REGION"]}')""")
    con.execute(f"""CREATE SECRET polaris (
        TYPE iceberg, CLIENT_ID '{env["POLARIS_CLIENT_ID"]}',
        CLIENT_SECRET '{env["POLARIS_CLIENT_SECRET"]}',
        OAUTH2_SERVER_URI '{env["POLARIS_URI"]}/v1/oauth/tokens',
        OAUTH2_SCOPE 'PRINCIPAL_ROLE:ALL')""")
    con.execute(f"""ATTACH 'lakehouse' AS lakehouse (
        TYPE iceberg, ENDPOINT '{env["POLARIS_URI"]}', SECRET polaris,
        ACCESS_DELEGATION_MODE 'none', READ_ONLY)""")
    return con
