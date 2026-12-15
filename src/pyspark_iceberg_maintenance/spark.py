"""The PySpark session: a Spark Connect client of the Sail server in the stack."""

from collections.abc import Mapping

from pyspark.sql import SparkSession

CATALOG = "lakehouse"  # the Iceberg catalog in Polaris, as Sail names it (docker-compose.yml)


def session(env: Mapping[str, str]) -> SparkSession:
    """A session on `SPARK_REMOTE` (sc://localhost:50061 by default). The code is plain
    PySpark: pointed at a Spark 4 Connect server, it runs there unchanged."""
    return SparkSession.builder.remote(
        env.get("SPARK_REMOTE", "sc://localhost:50061")
    ).getOrCreate()
