import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _():
    import marimo as mo

    return (mo,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # How do daily event files become a clean silver table?

    *pyspark-iceberg-maintenance · PySpark, Sail, Apache Iceberg, Apache Polaris, Garage, DuckDB*

    Every day the shop's server delivers one file of click events. The file is dirty in the
    ways real deliveries are: some events are in it twice, some arrive days after they
    happened, and from 2026-02-01 the events carry a new field. This notebook loads four days
    with PySpark into two Iceberg tables: **bronze** keeps each file as it came, **silver**
    keeps each event once.

    The PySpark code runs on **Sail**, a Spark Connect server written in Rust: the client is
    plain PySpark (`pyspark-client`), Sail runs the plans without a JVM. The tables live in
    **Apache Polaris**, an Iceberg REST catalog, with their files in Garage (S3). Each claim
    below is an `assert`.

    **What it shows**

    1. **A day's file has duplicates.** The same `event_id` twice.
    2. **Bronze keeps the file as it came**, in a partition per arrival day; loading the day
       again replaces the partition.
    3. **Silver keeps each event once:** `MERGE INTO` after deduplicating the day.
    4. **A copy that arrives a day later is skipped too.**
    5. **A new field becomes a new column**, in both tables.
    6. **Another engine reads silver through the catalog:** DuckDB counts the same events as
       the files hold.

    *Run it yourself:* `make up`, `make data`, then `make nb`. The notebook writes to a
    namespace of its own, made fresh on every run, so it never touches the stack's `bronze`
    and `silver`.
    """)


@app.cell
def _():
    import datetime as dt

    from pyspark_iceberg_maintenance import scratch, tables
    from pyspark_iceberg_maintenance.env import ROOT, stack_env
    from pyspark_iceberg_maintenance.reader import lakehouse_duckdb
    from pyspark_iceberg_maintenance.spark import session

    env = stack_env()
    spark = session(env)
    duck = lakehouse_duckdb(env)
    NS = scratch.fresh_namespace(spark, "nb01")
    T = tables.Tables.in_namespace(NS)
    DAYS = tables.days(dt.date(2026, 1, 30), dt.date(2026, 2, 2))

    def host_file(day: dt.date) -> str:
        """The same file Sail reads at /data/..., from the host, for DuckDB."""
        return str(ROOT / "data" / "clickstream" / f"dt={day.isoformat()}" / "events.jsonl")

    print(f"PySpark through {env.get('SPARK_REMOTE')}; tables {T.bronze}, {T.silver}")
    return DAYS, T, duck, host_file, spark, tables


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. A day's file has duplicates

    DuckDB reads the first day's file straight from disk. The site retries a request it got
    no answer to, so the server receives some events twice: the same `event_id`, the same
    content, a little later.
    """)


@app.cell
def _(DAYS, duck, host_file):
    lines, events = duck.execute(
        f"SELECT count(*), count(DISTINCT event_id) FROM read_json('{host_file(DAYS[0])}')"
    ).fetchone()
    twice = duck.execute(
        f"""SELECT event_id, event_type, server_ts FROM read_json('{host_file(DAYS[0])}')
            QUALIFY count(*) OVER (PARTITION BY event_id) > 1 ORDER BY event_id, server_ts
            LIMIT 4"""
    )

    assert lines > events
    print(f"{DAYS[0]}: {lines} lines, {events} distinct events, {lines - events} copies")
    twice
    return events, lines


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Bronze keeps the file as it came

    `load_bronze` reads the file with an explicit schema (Spark would otherwise guess the
    types), adds the arrival day, and writes with `overwritePartitions()`: the day's partition
    is replaced, the others stay. So loading a day twice leaves the same rows, and a file
    delivered again with fixes simply replaces the old one. Bronze keeps the copies: it is the
    record of what arrived.
    """)


@app.cell
def _(DAYS, T, lines, spark, tables):
    first, _ = tables.load_bronze(spark, T, DAYS[0])
    again, _ = tables.load_bronze(spark, T, DAYS[0])
    _files = spark.sql(
        f"""SELECT partition, count(*) AS files, sum(record_count) AS rows
            FROM {T.bronze}.files GROUP BY 1"""
    ).toPandas()

    assert first == again == lines == spark.table(T.bronze).count()
    assert len(_files) == 1, "one partition: the arrival day"
    print(f"bronze: {first} rows after the first load, {again} after the second")
    _files
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Silver keeps each event once

    Silver is loaded with `MERGE INTO ... WHEN NOT MATCHED THEN INSERT`: events whose
    `event_id` silver already has are skipped. The day is deduplicated first, with
    `row_number()` over `event_id`, keeping the first copy that reached the server. MERGE alone
    would not do it: two copies of a new event are both "not matched", so both would be
    inserted.

    Silver is partitioned by the day the event *happened* (`days(event_ts)`), not the day it
    arrived, because that is how its readers filter.
    """)


@app.cell
def _(DAYS, T, events, spark, tables):
    inserted = tables.merge_silver(spark, T, DAYS[0])
    _dupes = spark.sql(f"SELECT count(*) - count(DISTINCT event_id) AS d FROM {T.silver}").first()

    assert inserted == events and _dupes["d"] == 0
    print(f"silver: {inserted} events inserted, 0 duplicates")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. A copy that arrives a day later is skipped too

    Some retries land after midnight, in the next day's file. Deduplicating within the day
    cannot see them; the MERGE does, because silver already holds the first copy. The next day
    inserts exactly its events that silver does not have yet.
    """)


@app.cell
def _(DAYS, T, duck, host_file, spark, tables):
    _day = tables.load_day(spark, T, DAYS[1])
    late_copies = duck.execute(
        f"""SELECT count(DISTINCT event_id) FROM read_json('{host_file(DAYS[1])}')
            WHERE event_id IN (SELECT event_id FROM read_json('{host_file(DAYS[0])}'))"""
    ).fetchone()[0]
    _second = duck.execute(
        f"SELECT count(DISTINCT event_id) FROM read_json('{host_file(DAYS[1])}')"
    ).fetchone()[0]

    assert late_copies > 0
    assert _day.silver_inserted == _second - late_copies
    print(
        f"{DAYS[1]}: {_second} distinct events, {late_copies} of them already in silver "
        f"from {DAYS[0]}; silver +{_day.silver_inserted}"
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. A new field becomes a new column

    From 2026-02-01 the events carry `utm_campaign`, the campaign that brought the visit.
    Before writing a day, `load_bronze` compares the file's fields with the table's columns
    and adds what is missing to both tables (`ALTER TABLE ... ADD COLUMNS`). Iceberg changes
    only the metadata: no file is rewritten, and older rows read the column as null.
    """)


@app.cell
def _(DAYS, T, spark, tables):
    loads = [tables.load_day(spark, T, d) for d in DAYS[2:]]
    _by_day = spark.sql(
        f"""SELECT date(event_ts) AS day, count(*) AS events, count(utm_campaign) AS with_utm
            FROM {T.silver} GROUP BY 1 ORDER BY 1"""
    ).toPandas()

    assert loads[0].new_columns == ["utm_campaign"] and loads[1].new_columns == []
    assert "utm_campaign" in spark.table(T.bronze).columns
    _utm = spark.sql(
        f"""SELECT _arrival_day >= DATE '2026-02-01' AS new_files, count(utm_campaign) AS n
            FROM {T.bronze} GROUP BY 1"""
    ).collect()
    assert {r["new_files"]: r["n"] for r in _utm}[False] == 0, "no campaign before 2026-02-01"
    for _l in loads:
        print(
            f"{_l.day}: bronze {_l.bronze_rows}, silver +{_l.silver_inserted}, new {_l.new_columns}"
        )
    _by_day
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Another engine reads silver through the catalog

    The tables are plain Iceberg in Polaris. DuckDB attaches the same catalog and reads
    silver without knowing who wrote it. Its count is the number of distinct events in the
    four files: every event once, none lost.
    """)


@app.cell
def _(DAYS, T, duck, host_file):
    _files = ", ".join(f"'{host_file(d)}'" for d in DAYS)
    in_files = duck.execute(
        f"SELECT count(DISTINCT event_id) FROM read_json([{_files}])"
    ).fetchone()[0]
    _name = T.silver.removeprefix("lakehouse.")
    in_silver, distinct = duck.execute(
        f"SELECT count(*), count(DISTINCT event_id) FROM lakehouse.{_name}"
    ).fetchone()

    assert in_silver == distinct == in_files
    print(f"DuckDB: {in_silver} rows in silver = {in_files} distinct events in the files")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## What next

    Each MERGE above committed a snapshot and wrote a few small files, one into every
    partition the day's events touched, late ones included. Notebook 02 loads two weeks and
    looks at what that does to the table, and at the procedures that clean it up.

    The tables stay until the next run of this notebook. The stack's own tables, `bronze.events`
    and `silver.events`, are loaded by `make load`.
    """)


if __name__ == "__main__":
    app.run()
