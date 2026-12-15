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
    # What do late events do to an Iceberg table, and how do you keep it healthy?

    *pyspark-iceberg-maintenance · PySpark, Sail, Apache Iceberg, Apache Polaris, Garage*

    Silver is partitioned by the day an event happened, so a reader of one day opens one
    partition. But events arrive late: each day's file holds events from the last few days.
    A daily `MERGE` therefore writes a small file into several partitions, and commits one
    more snapshot. After two weeks the table is made of many small files and a long history,
    and nothing removes either by itself.

    This notebook loads two weeks (as notebook 01 loads four days), looks at what the table is
    made of, and runs the three maintenance procedures every Iceberg table needs, each a Spark
    SQL `CALL` that PySpark sends to Sail. Each claim below is an `assert`.

    **What it shows**

    1. **Every day's file touches several partitions.**
    2. **Small files and snapshots pile up**, in silver and in bronze.
    3. **Every snapshot is a version of the table:** time travel reads the first day.
    4. **Compaction rewrites the small files**, after its default skips them all.
    5. **Expiring snapshots deletes the old files**, after its default keeps them all.
    6. **Orphan files: the cleanup that waits a day.**

    *Run it yourself:* `make up`, `make data`, then `make nb`. The notebook writes to a
    namespace of its own, made fresh on every run; it takes about ten seconds.
    """)


@app.cell
def _():
    import datetime as dt

    from pyspark_iceberg_maintenance import maintenance, scratch, tables
    from pyspark_iceberg_maintenance.env import stack_env
    from pyspark_iceberg_maintenance.spark import session

    env = stack_env()
    spark = session(env)
    NS = scratch.fresh_namespace(spark, "nb02")
    T = tables.Tables.in_namespace(NS)
    DAYS = tables.days(dt.date(2026, 1, 25), dt.date(2026, 2, 7))
    loads = [tables.load_day(spark, T, d) for d in DAYS]

    def health(table: str) -> str:
        h = maintenance.health(spark, table)
        return (
            f"{h.files} data files in {h.partitions} partitions, avg {h.avg_kb:.0f} KB, "
            f"{h.snapshots} snapshot{'s' if h.snapshots != 1 else ''}"
        )

    print(f"{len(loads)} days loaded into {T.bronze} and {T.silver}")
    return DAYS, NS, T, health, loads, maintenance, spark


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Every day's file touches several partitions

    Per arrival day, bronze knows the dates its events happened on. Most are from that day,
    a few hundred from the days before: a phone that was offline, a request retried later.
    One partition even lies a day ahead, from a client whose clock runs fast.
    """)


@app.cell
def _(T, spark):
    spread = spark.sql(
        f"""SELECT _arrival_day AS arrived, count(DISTINCT date(event_ts)) AS event_dates,
                   min(date(event_ts)) AS earliest,
                   count_if(date(event_ts) < _arrival_day) AS late_events
            FROM {T.bronze} GROUP BY 1 ORDER BY 1"""
    ).toPandas()

    assert (spread["event_dates"] >= 3).all()
    spread
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Small files and snapshots pile up

    Iceberg's metadata tables say what a table is made of: `.files` lists the data files of
    the current snapshot, `.snapshots` every commit. Silver has a file in a partition for each
    day that wrote to it, and a snapshot per load. Bronze has the same problem for another
    reason: Sail, like Spark, writes a file per parallel task, so a single day's file becomes
    several files.

    Small files make every reader slower: each file is one more request to S3 and one more
    entry in the metadata to plan over.
    """)


@app.cell
def _(T, health, spark):
    per_partition = spark.sql(
        f"""SELECT partition.event_ts_day AS day, count(*) AS files,
                   round(sum(file_size_in_bytes) / 1024) AS kb
            FROM {T.silver}.files GROUP BY 1 ORDER BY 1"""
    ).toPandas()
    _silver = spark.sql(f"SELECT count(*) AS n FROM {T.silver}.snapshots").first()["n"]

    assert per_partition["files"].sum() > len(per_partition), "more files than partitions"
    assert _silver == 14, "a snapshot per daily MERGE"
    print(f"silver: {health(T.silver)}")
    print(f"bronze: {health(T.bronze)}")
    per_partition
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Every snapshot is a version of the table

    The history is what time travel reads: `VERSION AS OF <snapshot id>` returns the table as
    it was after that commit. Here, the first snapshot holds exactly the first day's events.
    That is also why history costs storage: every file a kept snapshot needs stays in Garage.
    """)


@app.cell
def _(T, loads, spark):
    first_snapshot = spark.sql(
        f"SELECT snapshot_id FROM {T.silver}.snapshots ORDER BY committed_at LIMIT 1"
    ).first()[0]
    then = spark.sql(f"SELECT count(*) AS n FROM {T.silver} VERSION AS OF {first_snapshot}").first()

    assert then["n"] == loads[0].silver_inserted
    print(f"silver at its first snapshot ({first_snapshot}): {then['n']} rows, the first day's")
    return (first_snapshot,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. Compaction rewrites the small files

    `rewrite_data_files` reads the files of a partition and writes them again as fewer, bigger
    ones, in a new snapshot; the rows do not change. Called with its defaults, it does nothing
    here: it skips a partition with fewer than 5 files (`min-input-files`), and no partition
    of two weeks has 5. Lowered to 2, it rewrites every partition that has more than one file.

    Readers see the change at once, and the next snapshot still has the same rows: the
    fingerprint (rows, distinct events, a sum) is checked before and after. Bronze gets the
    same treatment.
    """)


@app.cell
def _(NS, T, health, maintenance, spark):
    _default = spark.sql(
        f"CALL lakehouse.system.rewrite_data_files(table => '{NS}.silver_events')"
    ).first()
    before = {t: maintenance.fingerprint(spark, t) for t in (T.silver, T.bronze)}
    compacted = maintenance.compact(spark, T.silver, min_input_files=2)
    _bronze = maintenance.compact(spark, T.bronze, min_input_files=2)
    _after = maintenance.health(spark, T.silver)

    assert _default["rewritten_data_files_count"] == 0, "the defaults skip every partition"
    assert _after.files == _after.partitions, "one file per partition"
    assert maintenance.health(spark, T.bronze).files == 14, "one file per arrival day"
    assert {t: maintenance.fingerprint(spark, t) for t in before} == before, "rows unchanged"
    print(f"defaults: {_default['rewritten_data_files_count']} files rewritten")
    print(
        f"min-input-files 2: silver {compacted['rewritten_data_files_count']} files into "
        f"{compacted['added_data_files_count']}, bronze {_bronze['rewritten_data_files_count']} "
        f"into {_bronze['added_data_files_count']}"
    )
    print(f"silver: {health(T.silver)}")
    print(f"bronze: {health(T.bronze)}")
    return (compacted,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. Expiring snapshots deletes the old files

    Compaction added a snapshot; it deleted nothing. The small files are still in Garage,
    because the older snapshots still need them. `expire_snapshots` forgets snapshots and
    deletes the files only they needed. With its defaults it keeps every snapshot younger than
    5 days, so on a table loaded a minute ago it does nothing.

    Here it keeps only the last snapshot, so the effect is plain to see. A production table
    keeps days of history, as long as anyone may need to time-travel or roll back, and runs
    the expiry on a schedule. Time travel to an expired snapshot fails afterwards.
    """)


@app.cell
def _(NS, T, compacted, first_snapshot, health, maintenance, spark):
    _default = spark.sql(
        f"CALL lakehouse.system.expire_snapshots(table => '{NS}.silver_events')"
    ).first()
    expired = maintenance.expire_snapshots(spark, T.silver, retain_last=1)
    try:
        spark.sql(f"SELECT count(*) FROM {T.silver} VERSION AS OF {first_snapshot}").collect()
        travelled = True
    except Exception:  # the snapshot is gone
        travelled = False

    assert _default["deleted_data_files_count"] == 0, "the default keeps 5 days"
    assert expired["deleted_data_files_count"] == compacted["rewritten_data_files_count"]
    assert maintenance.health(spark, T.silver).snapshots == 1
    assert not travelled, "time travel to an expired snapshot must fail"
    print(f"defaults: {_default['deleted_data_files_count']} files deleted")
    print(
        f"keep the last snapshot: {expired['deleted_data_files_count']} data files and "
        f"{expired['deleted_manifest_lists_count']} manifest lists deleted"
    )
    print(f"silver: {health(T.silver)}; time travel to {first_snapshot} now fails")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Orphan files: the cleanup that waits a day

    A write that fails after it wrote its files, before its commit, leaves files no snapshot
    knows: *orphans*. `remove_orphan_files` lists the table's folder and deletes them. It only
    touches files older than `older_than`, 3 days by default, and refuses anything under 24
    hours: a write in progress has files no snapshot knows yet, and deleting them would break
    its commit. So orphans are always cleaned up late, on a schedule; here there are none.
    """)


@app.cell
def _(NS, T, maintenance, spark):
    orphans = maintenance.orphan_files(spark, T.silver, dry_run=True)
    try:
        spark.sql(
            f"""CALL lakehouse.system.remove_orphan_files(table => '{NS}.silver_events',
                older_than => current_timestamp(), dry_run => true)"""
        ).collect()
        refused = None
    except Exception as e:
        refused = str(e).splitlines()[0]

    assert orphans == []
    assert refused is not None and "24 hours" in refused
    print(f"orphans older than 3 days (dry run): {orphans}")
    print(f"older_than => now: refused, {refused!r}")
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## What next

    - **On a schedule.** Compaction and expiry are what a nightly maintenance job runs; `make
      maintain` does it for the stack's `silver.events`. Compaction can conflict with a writer
      committing at the same moment: one of the two retries.
    - **Fewer small files to begin with.** A table can be written sorted, or with fewer,
      bigger writes; a stream that commits every few seconds makes the most small files.
    - The namespace stays until the next run of this notebook.
    """)


if __name__ == "__main__":
    app.run()
