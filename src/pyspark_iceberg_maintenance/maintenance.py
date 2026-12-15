"""What a table is made of, and the procedures that keep it small and fast.

Every commit is a snapshot, and every snapshot keeps the files it needs. A daily MERGE into a
table partitioned by event date writes a small file into each partition the day's events
touch, late ones included, so small files pile up in the older partitions. Three procedures
undo that, each a Spark SQL `CALL`:

- `rewrite_data_files` rewrites the small files of a partition into fewer, bigger ones, in a
  new snapshot; the rows do not change. It skips a partition with fewer than
  `min-input-files` files (5 by default).
- `expire_snapshots` forgets old snapshots and deletes the files only they needed. It keeps
  every snapshot younger than `older_than` (5 days by default) and the last `retain_last`.
  Time travel to an expired snapshot fails afterwards.
- `remove_orphan_files` deletes files in the table's folder that no snapshot knows, left by
  failed writes. It only touches files older than `older_than` (3 days by default), because a
  write in progress has files no snapshot knows yet.
"""

from dataclasses import dataclass

from pyspark.sql import Row, SparkSession

from pyspark_iceberg_maintenance.spark import CATALOG


@dataclass(frozen=True)
class Health:
    files: int
    partitions: int
    avg_kb: float
    snapshots: int


def _procedure_table(table: str) -> str:
    """Procedures take the table without the catalog: `silver.events`."""
    return table.removeprefix(f"{CATALOG}.")


def health(spark: SparkSession, table: str) -> Health:
    files = spark.sql(f"""
        SELECT count(*) AS files, count(DISTINCT partition) AS partitions,
               coalesce(round(avg(file_size_in_bytes) / 1024, 1), 0) AS avg_kb
        FROM {table}.files""").first()
    snapshots = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()["n"]
    return Health(files["files"], files["partitions"], float(files["avg_kb"]), snapshots)


def fingerprint(spark: SparkSession, table: str) -> tuple:
    """Rows, distinct events and a sum: equal before and after a rewrite of the files."""
    return tuple(
        spark.sql(
            f"SELECT count(*), count(DISTINCT event_id), sum(coalesce(quantity, 0)) FROM {table}"
        ).first()
    )


def compact(spark: SparkSession, table: str, min_input_files: int = 2) -> Row:
    return spark.sql(f"""
        CALL {CATALOG}.system.rewrite_data_files(
            table => '{_procedure_table(table)}',
            options => map('min-input-files', '{min_input_files}'))""").first()


def expire_snapshots(spark: SparkSession, table: str, retain_last: int = 1) -> Row:
    """Expire every snapshot but the last `retain_last`, however young. A real table keeps
    days of history; this keeps one snapshot so the effect is plain to see."""
    return spark.sql(f"""
        CALL {CATALOG}.system.expire_snapshots(
            table => '{_procedure_table(table)}',
            older_than => current_timestamp(), retain_last => {retain_last})""").first()


def orphan_files(spark: SparkSession, table: str, dry_run: bool = True) -> list[str]:
    rows = spark.sql(f"""
        CALL {CATALOG}.system.remove_orphan_files(
            table => '{_procedure_table(table)}', dry_run => {str(dry_run).lower()})""").collect()
    return [r[0] for r in rows]


def maintain(spark: SparkSession, table: str) -> dict:
    """Compact, then expire: what a scheduled maintenance job runs."""
    before = health(spark, table)
    rows = fingerprint(spark, table)
    compacted = compact(spark, table)
    if fingerprint(spark, table) != rows:
        raise RuntimeError(f"{table}: the rows changed during compaction")
    expired = expire_snapshots(spark, table)
    return {
        "before": before,
        "rewritten": compacted["rewritten_data_files_count"],
        "added": compacted["added_data_files_count"],
        "deleted_files": expired["deleted_data_files_count"],
        "after": health(spark, table),
    }
