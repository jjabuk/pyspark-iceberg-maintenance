import datetime as dt

from pyspark_iceberg_maintenance.layout import opened_in_plan
from pyspark_iceberg_maintenance.maintenance import _procedure_table
from pyspark_iceberg_maintenance.tables import TYPES, Tables, days, event_file


def test_days_include_both_ends():
    got = days(dt.date(2026, 1, 31), dt.date(2026, 2, 2))
    assert got == [dt.date(2026, 1, 31), dt.date(2026, 2, 1), dt.date(2026, 2, 2)]


def test_a_namespace_of_its_own_holds_both_tables():
    t = Tables.in_namespace("nb01_abc123")
    assert t.bronze == "lakehouse.nb01_abc123.bronze_events"
    assert t.silver == "lakehouse.nb01_abc123.silver_events"
    assert Tables().silver == "lakehouse.silver.events"


def test_the_server_reads_the_generators_layout():
    assert event_file(dt.date(2026, 2, 1)) == "/data/clickstream/dt=2026-02-01/events.jsonl"


def test_procedures_name_the_table_without_the_catalog():
    assert _procedure_table("lakehouse.silver.events") == "silver.events"


def test_the_ids_and_times_have_their_types():
    assert TYPES["event_id"] == "STRING"
    assert TYPES["server_ts"] == TYPES["event_ts"] == "TIMESTAMP"
    assert TYPES["utm_campaign"] == "STRING"


def test_files_opened_sums_every_scan_of_the_plan():
    plan = "DataSourceExec: metrics=[files_opened=3, bytes=10]\n  DataSourceExec: files_opened=2"
    assert opened_in_plan(plan) == 5
    assert opened_in_plan("ProjectionExec: no scan") == 0
