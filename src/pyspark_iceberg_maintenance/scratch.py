"""Namespaces of their own for the notebooks and the tests, cleared on the next run.

A run writes to `<prefix>_<hex>` in the catalog, so it never meets the stack's bronze and
silver or an earlier run. `fresh_namespace` drops what earlier runs of the same prefix left:
each table with PURGE, which makes Polaris delete its files from Garage too, then the
namespace. Polaris deletes the files in the background; the new run writes elsewhere, so it
does not wait for that.
"""

import uuid

from pyspark.sql import SparkSession

from pyspark_iceberg_maintenance.spark import CATALOG


def namespaces(spark: SparkSession) -> list[str]:
    return [r[0] for r in spark.sql(f"SHOW DATABASES IN {CATALOG}").collect()]


def drop_namespace(spark: SparkSession, namespace: str) -> None:
    for row in spark.sql(f"SHOW TABLES IN {CATALOG}.{namespace}").collect():
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{namespace}.{row['tableName']} PURGE")
    spark.sql(f"DROP DATABASE IF EXISTS {CATALOG}.{namespace}")


def fresh_namespace(spark: SparkSession, prefix: str) -> str:
    """Drop the namespaces earlier runs named `<prefix>_*`; return a new name (not created)."""
    for namespace in namespaces(spark):
        if namespace.startswith(f"{prefix}_"):
            drop_namespace(spark, namespace)
    return f"{prefix}_{uuid.uuid4().hex[:6]}"
