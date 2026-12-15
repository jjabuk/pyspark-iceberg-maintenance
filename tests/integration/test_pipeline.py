"""Bronze, silver and their maintenance on Sail, checked against the event files.

DuckDB reads the files on the host and, through Polaris, the tables Sail wrote: what silver
holds must be what the files hold, each event once, before and after maintenance.
"""

import datetime as dt

import pytest

from pyspark_iceberg_maintenance import maintenance
from pyspark_iceberg_maintenance.tables import days, load_day

from .conftest import host_files

pytestmark = pytest.mark.integration

# Around the day `utm_campaign` appears, so the loads also evolve the schema.
DAYS = days(dt.date(2026, 1, 30), dt.date(2026, 2, 2))


def silver_in_duckdb(duck, tables) -> tuple[int, int]:
    name = tables.silver.removeprefix("lakehouse.")
    return duck.execute(
        f"SELECT count(*), count(DISTINCT event_id) FROM lakehouse.{name}"
    ).fetchone()


def distinct_events(duck, days_) -> int:
    return duck.execute(
        f"SELECT count(DISTINCT event_id) FROM read_json({host_files(days_)})"
    ).fetchone()[0]


def test_silver_holds_every_event_of_the_files_once(spark, duck, tables):
    loads = [load_day(spark, tables, d) for d in DAYS]

    assert [load.new_columns for load in loads] == [[], [], ["utm_campaign"], []]
    rows, distinct = silver_in_duckdb(duck, tables)
    assert rows == distinct == distinct_events(duck, DAYS)
    lines = duck.execute(f"SELECT count(*) FROM read_json({host_files(DAYS)})").fetchone()[0]
    assert spark.table(tables.bronze).count() == lines, "bronze keeps every line, copies too"


def test_a_day_loaded_again_changes_nothing(spark, tables):
    first = load_day(spark, tables, DAYS[0])
    second = load_day(spark, tables, DAYS[1])
    again = load_day(spark, tables, DAYS[0])

    assert again.bronze_rows == first.bronze_rows, "the day's partition is replaced"
    assert again.silver_inserted == 0
    assert spark.table(tables.bronze).count() == first.bronze_rows + second.bronze_rows


def test_maintenance_keeps_the_rows_and_shrinks_the_table(spark, duck, tables):
    for d in DAYS:
        load_day(spark, tables, d)
    before = maintenance.health(spark, tables.silver)
    rows_before = silver_in_duckdb(duck, tables)

    result = maintenance.maintain(spark, tables.silver)

    after = maintenance.health(spark, tables.silver)
    assert before.files > before.partitions, "late events left several files per partition"
    assert after.files == after.partitions and after.snapshots == 1
    assert result["deleted_files"] == result["rewritten"]
    # Another engine still reads every row once the old files are gone.
    assert silver_in_duckdb(duck, tables) == rows_before
