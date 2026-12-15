"""Fixtures for tests that need the running stack (`make up`) and the event files (`make data`).

Every test writes to an Iceberg namespace of its own, dropped afterwards, so the stack's
bronze and silver are not touched.
"""

import pytest

from pyspark_iceberg_maintenance import scratch
from pyspark_iceberg_maintenance.env import ROOT, stack_env
from pyspark_iceberg_maintenance.reader import lakehouse_duckdb
from pyspark_iceberg_maintenance.spark import session
from pyspark_iceberg_maintenance.tables import Tables


@pytest.fixture(scope="session")
def env() -> dict[str, str]:
    try:
        env = stack_env()
    except FileNotFoundError as e:
        pytest.fail(str(e))
    if not (ROOT / "data" / "clickstream").exists():
        pytest.fail("no event files: run `make data` first")
    return env


@pytest.fixture(scope="session")
def spark(env):
    return session(env)


@pytest.fixture
def duck(env):
    con = lakehouse_duckdb(env)
    yield con
    con.close()


@pytest.fixture
def tables(spark):
    """Bronze and silver in a throwaway namespace, dropped with their files after the test."""
    namespace = scratch.fresh_namespace(spark, "test")
    yield Tables.in_namespace(namespace)
    scratch.drop_namespace(spark, namespace)


def host_files(days) -> str:
    """The event files of `days`, as DuckDB on the host reads them."""
    paths = [ROOT / "data" / "clickstream" / f"dt={d.isoformat()}" / "events.jsonl" for d in days]
    return "[" + ", ".join(f"'{p}'" for p in paths) + "]"
