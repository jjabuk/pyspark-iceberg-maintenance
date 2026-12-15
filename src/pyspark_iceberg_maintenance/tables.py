"""Bronze and silver: the day's event file as it came, and one row per event.

bronze  `lakehouse.bronze.events`: every line of every file, duplicates included, with the
        day the file arrived (`_arrival_day`, the table's partition). Loading a day replaces
        its partition, so loading it again never doubles the rows.
silver  `lakehouse.silver.events`: one row per `event_id`, partitioned by the day the event
        happened (`days(event_ts)`), the way readers filter it. A day goes in by MERGE INTO:
        events silver has already are skipped, new ones inserted. The day's rows are
        deduplicated first: two copies of an event are both "not matched", so MERGE alone
        would insert both.

A field that appears in the files (`utm_campaign`, from 2026-02-01) becomes a column of both
tables before the day is written; older rows read it as null.
"""

import datetime as dt
from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark_iceberg_maintenance.spark import CATALOG

# The types of the events' fields. A field not listed here arrives as a string.
TYPES = {
    "event_id": "STRING",
    "event_type": "STRING",
    "event_ts": "TIMESTAMP",
    "server_ts": "TIMESTAMP",
    "cookie_id": "STRING",
    "user_id": "BIGINT",
    "country": "STRING",
    "device": "STRING",
    "user_agent": "STRING",
    "page_type": "STRING",
    "page_url": "STRING",
    "product_id": "BIGINT",
    "quantity": "BIGINT",
    "utm_campaign": "STRING",
}
ARRIVAL = "_arrival_day"
DATA = "/data/clickstream"  # the event files, as the Sail server sees them


@dataclass(frozen=True)
class Tables:
    """Where a run writes: the stack's `bronze.events` and `silver.events`, or the two tables
    of a namespace of its own (a notebook's, a test's)."""

    bronze: str = f"{CATALOG}.bronze.events"
    silver: str = f"{CATALOG}.silver.events"

    @classmethod
    def in_namespace(cls, namespace: str) -> "Tables":
        return cls(f"{CATALOG}.{namespace}.bronze_events", f"{CATALOG}.{namespace}.silver_events")


@dataclass(frozen=True)
class DayLoad:
    day: dt.date
    bronze_rows: int
    silver_inserted: int
    new_columns: list[str]


def event_file(day: dt.date, root: str = DATA) -> str:
    return f"{root}/dt={day.isoformat()}/events.jsonl"


def _columns(spark: SparkSession, table: str) -> list[str]:
    return spark.table(table).columns


def _namespace(table: str) -> str:
    return table.rsplit(".", 1)[0]


def prepare(
    spark: SparkSession,
    tables: Tables,
    fields: list[str],
    silver_partition: str = "days(event_ts)",
) -> list[str]:
    """Create the tables on the first load; add the fields they lack. Returns those fields.

    Silver is created partitioned by `silver_partition`; notebook 04 starts one by month."""
    for table in (tables.bronze, tables.silver):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {_namespace(table)}")
    ordered = [f for f in TYPES if f in fields] + [f for f in fields if f not in TYPES]
    ddl = ", ".join(f"{f} {TYPES.get(f, 'STRING')}" for f in ordered)
    if not spark.catalog.tableExists(tables.bronze):
        spark.sql(
            f"CREATE TABLE {tables.bronze} ({ddl}, {ARRIVAL} DATE) USING iceberg "
            f"PARTITIONED BY ({ARRIVAL})"
        )
    if not spark.catalog.tableExists(tables.silver):
        spark.sql(
            f"CREATE TABLE {tables.silver} ({ddl}) USING iceberg "
            f"PARTITIONED BY ({silver_partition})"
        )
    new = [f for f in ordered if f not in _columns(spark, tables.bronze)]
    if new:
        added = ", ".join(f"{f} {TYPES.get(f, 'STRING')}" for f in new)
        for table in (tables.bronze, tables.silver):
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({added})")
    return new


def load_bronze(
    spark: SparkSession, tables: Tables, day: dt.date, root: str = DATA
) -> tuple[int, list[str]]:
    """The day's file into its bronze partition, replacing what was there. Returns the rows
    written and the fields that became new columns."""
    path = event_file(day, root)
    new = prepare(spark, tables, spark.read.json(path).columns)
    columns = [c for c in _columns(spark, tables.bronze) if c != ARRIVAL]
    schema = ", ".join(f"{c} {TYPES.get(c, 'STRING')}" for c in columns)
    rows = (
        spark.read.schema(schema)
        .json(path)
        .withColumn(ARRIVAL, F.lit(day.isoformat()).cast("date"))
    )
    rows.writeTo(tables.bronze).overwritePartitions()
    return spark.table(tables.bronze).where(
        F.col(ARRIVAL) == F.lit(day.isoformat()).cast("date")
    ).count(), new


def merge_silver(spark: SparkSession, tables: Tables, day: dt.date) -> int:
    """The day's new events into silver, each once. Returns how many it inserted."""
    columns = _columns(spark, tables.silver)
    before = spark.table(tables.silver).count()
    spark.sql(f"""
        MERGE INTO {tables.silver} t
        USING (
            SELECT {", ".join(columns)} FROM (
                SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY server_ts) AS copy
                FROM {tables.bronze} WHERE {ARRIVAL} = DATE '{day.isoformat()}')
            WHERE copy = 1
        ) s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN
            INSERT ({", ".join(columns)}) VALUES ({", ".join(f"s.{c}" for c in columns)})
    """)
    return spark.table(tables.silver).count() - before


def load_day(spark: SparkSession, tables: Tables, day: dt.date, root: str = DATA) -> DayLoad:
    bronze_rows, new = load_bronze(spark, tables, day, root)
    return DayLoad(day, bronze_rows, merge_silver(spark, tables, day), new)


def days(first: dt.date, last: dt.date) -> list[dt.date]:
    return [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]
