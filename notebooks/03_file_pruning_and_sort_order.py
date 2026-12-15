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
    # Which files does a query never open?

    *pyspark-iceberg-maintenance · PySpark, Sail, Apache Iceberg, Apache Polaris, Garage*

    Reading less is the cheapest way to a faster query. Before it opens a data file, Iceberg
    checks the query's filter against what the metadata knows about the file: its partition,
    and per column the smallest and largest value. A file that cannot hold a matching row is
    skipped. This notebook loads two weeks into bronze and silver, as notebook 02 does, and
    counts the files each query opens. Each claim below is an `assert`.

    **What it shows**

    1. **A filter on the event date opens one partition of silver**, though the filter names
       `event_ts`, not a partition column.
    2. **Late events widen a file's range.** In bronze, partitioned by arrival day, a filter on
       the event date opens the files of three arrival days.
    3. **Min/max can only rule a file out.** Looking up one user opens nearly every file.
    4. **Some queries open no file at all:** a count or a maximum comes from the metadata.
    5. **A sort order narrows the ranges.** Sorted by `user_id`, the same lookup opens a
       fraction of the files. Sail's compaction cannot sort, so the table is rewritten.

    *Run it yourself:* `make up`, `make data`, then `make nb`. The notebook writes to a
    namespace of its own, made fresh on every run; it takes about fifteen seconds.
    """)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## How to count opened files without a UI

    `EXPLAIN ANALYZE <query>` runs the query and prints the plan with what each step did; the
    step that reads Parquet reports `files_opened`. `layout.files_opened()` returns that
    number. Every query below sums a column, because a bare `count(*)` can be answered from
    the metadata alone (section 4).
    """)


@app.cell
def _():
    import datetime as dt

    import pandas as pd

    from pyspark_iceberg_maintenance import layout, maintenance, scratch, tables
    from pyspark_iceberg_maintenance.env import stack_env
    from pyspark_iceberg_maintenance.spark import session

    env = stack_env()
    spark = session(env)
    NS = scratch.fresh_namespace(spark, "nb03")
    T = tables.Tables.in_namespace(NS)
    for _day in tables.days(dt.date(2026, 1, 25), dt.date(2026, 2, 7)):
        tables.load_day(spark, T, _day)

    DAY = "event_ts >= TIMESTAMP '2026-02-03' AND event_ts < TIMESTAMP '2026-02-04'"

    def files_in(table: str) -> int:
        return spark.sql(f"SELECT count(*) AS n FROM {table}.files").first()["n"]

    def measure(table: str, condition: str) -> dict:
        sql = f"SELECT count(*) AS n, sum(length(page_url)) FROM {table} WHERE {condition}"
        return {
            "filter": condition,
            "rows": spark.sql(sql).first()["n"],
            "files opened": layout.files_opened(spark, sql),
            "files in table": files_in(table),
        }

    print(
        f"two weeks in {T.bronze} ({files_in(T.bronze)} files), {T.silver} ({files_in(T.silver)})"
    )
    return DAY, NS, T, files_in, layout, maintenance, measure, pd, spark, tables


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. A filter on the event date opens one partition

    Silver is partitioned by `days(event_ts)`: a *transform* of a column, not a column of its
    own. The query filters on `event_ts` itself, and Iceberg works out which day partitions
    can match (*hidden partitioning*). `date(event_ts) = ...` prunes the same way. The query
    opens exactly the files of the day's partition, several because each daily load wrote one
    there.
    """)


@app.cell
def _(DAY, T, measure, pd, spark):
    _in_partition = spark.sql(
        f"SELECT count(*) AS n FROM {T.silver}.files "
        f"WHERE partition.event_ts_day = DATE '2026-02-03'"
    ).first()["n"]
    by_day = [measure(T.silver, DAY), measure(T.silver, "date(event_ts) = DATE '2026-02-03'")]

    assert [r["files opened"] for r in by_day] == [_in_partition, _in_partition]
    assert by_day[0]["rows"] == by_day[1]["rows"]
    print(f"files in the partition of 2026-02-03: {_in_partition}")
    pd.DataFrame(by_day)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Late events widen a file's range

    Bronze is partitioned by the day a file arrived. A filter on the arrival day opens that
    partition: all its files, because Sail writes a file per parallel task.

    A filter on the event date is different. Bronze knows each file's smallest and largest
    `event_ts`, and a day's file holds events from up to two days earlier. So the files of the
    arrival days 3, 4 and 5 February all span 3 February, and all of them are opened. The
    files opened are exactly the files whose range contains the day.
    """)


@app.cell
def _(DAY, T, measure, mo, pd, spark):
    _ranges = spark.sql(
        f"""SELECT partition._arrival_day AS arrived, count(*) AS files,
                   min(readable_metrics.event_ts.lower_bound) AS earliest_event,
                   max(readable_metrics.event_ts.upper_bound) AS latest_event
            FROM {T.bronze}.files GROUP BY 1 ORDER BY 1"""
    ).toPandas()
    _span = spark.sql(
        f"""SELECT count(*) AS files, count(DISTINCT partition._arrival_day) AS days
            FROM {T.bronze}.files
            WHERE readable_metrics.event_ts.lower_bound < TIMESTAMP '2026-02-04'
              AND readable_metrics.event_ts.upper_bound >= TIMESTAMP '2026-02-03'"""
    ).first()
    _arrived = spark.sql(
        f"SELECT count(*) AS n FROM {T.bronze}.files "
        f"WHERE partition._arrival_day = DATE '2026-02-03'"
    ).first()["n"]
    bronze = [measure(T.bronze, "_arrival_day = DATE '2026-02-03'"), measure(T.bronze, DAY)]

    assert bronze[0]["files opened"] == _arrived, "the arrival day: one partition"
    assert bronze[1]["files opened"] == _span["files"], "the files whose range holds the day"
    assert _span["days"] == 3, "the files of three arrival days"
    mo.vstack([pd.DataFrame(bronze), _ranges])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Min/max can only rule a file out

    One user's events: a lookup support or a deletion request makes. Silver is not organized by
    user, and every day's file holds users from the whole range, so "inside the range" is true
    for nearly every file and they are all opened, for 31 rows. The few files skipped are the
    tiny ones a handful of late events made, whose range happens to miss the user. Inside the
    range means "maybe", never "yes".
    """)


@app.cell
def _(T, measure, pd, spark):
    _could_match = spark.sql(
        f"""SELECT count(*) AS n FROM {T.silver}.files
            WHERE readable_metrics.user_id.lower_bound <= 500
              AND readable_metrics.user_id.upper_bound >= 500"""
    ).first()["n"]
    by_user = measure(T.silver, "user_id = 500")

    assert by_user["files opened"] == _could_match
    assert by_user["files opened"] > 0.8 * by_user["files in table"]
    pd.DataFrame([by_user])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. Some queries open no file at all

    The manifests also store each file's row count, and per column its minimum and maximum.
    A `count(*)` filtered only on the partition needs nothing else, and neither does the
    latest `server_ts` of the whole table: Sail answers both from the metadata. The same
    count filtered on a user has to read.
    """)


@app.cell
def _(DAY, T, layout, pd, spark):
    _queries = [
        f"SELECT count(*) FROM {T.silver} WHERE {DAY}",
        f"SELECT max(server_ts) FROM {T.silver}",
        f"SELECT count(*) FROM {T.silver} WHERE user_id = 500",
    ]
    no_files = [{"query": q, "files opened": layout.files_opened(spark, q)} for q in _queries]

    assert [r["files opened"] for r in no_files][:2] == [0, 0]
    assert no_files[2]["files opened"] > 0
    pd.DataFrame(no_files)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. A sort order narrows the ranges

    To skip files on `user_id`, each file must hold a narrow range of users. That happens when
    a write **sorts by user before it splits into files**, and a table's sort order
    (`ALTER TABLE ... WRITE ORDERED BY user_id`) makes every write do that.

    Two weeks of this shop fit in a few MB, so a table here has one or a few files per day;
    production files are 128-512 MB and a day has many. To see the effect at this scale, the
    copy of silver below is written in files of 128 KB (`write.target-file-size-bytes`). The
    lookup of one user then opens nearly every file.
    """)


@app.cell
def _(NS, T, files_in, maintenance, measure, spark, tables):
    SMALL = f"lakehouse.{NS}.silver_small_files"
    _ddl = ", ".join(f"{c} {tables.TYPES.get(c, 'STRING')}" for c in spark.table(T.silver).columns)
    spark.sql(
        f"""CREATE TABLE {SMALL} ({_ddl}) USING iceberg PARTITIONED BY (days(event_ts))
            TBLPROPERTIES ('write.target-file-size-bytes' = '131072')"""
    )
    spark.sql(f"INSERT INTO {SMALL} SELECT * FROM {T.silver}")
    unsorted = measure(SMALL, "user_id = 500")
    rows_before = maintenance.fingerprint(spark, SMALL)

    def day_bounds():
        """The user range of each file of one day (2026-02-03)."""
        return spark.sql(
            f"""SELECT readable_metrics.user_id.lower_bound AS user_min,
                       readable_metrics.user_id.upper_bound AS user_max, record_count AS rows_
                FROM {SMALL}.files
                WHERE partition.event_ts_day = DATE '2026-02-03' ORDER BY 1 NULLS FIRST"""
        ).toPandas()

    unsorted_bounds = day_bounds()

    assert files_in(SMALL) > files_in(T.silver)
    assert unsorted["files opened"] > 0.8 * unsorted["files in table"]
    unsorted
    return SMALL, day_bounds, rows_before, unsorted, unsorted_bounds


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Compaction with a sort is the usual way to re-sort old files: `rewrite_data_files` with
    `strategy => 'sort'`. Sail 0.8 refuses it; its compaction only packs files together.
    So the table gets a sort order, and is rewritten onto itself with `INSERT OVERWRITE`,
    which writes with the sort order, in a new snapshot. The rows stay the same.
    """)


@app.cell
def _(NS, SMALL, maintenance, measure, pd, rows_before, spark, unsorted):
    try:
        spark.sql(
            f"""CALL lakehouse.system.rewrite_data_files(table => '{NS}.silver_small_files',
                strategy => 'sort', sort_order => 'user_id')"""
        ).collect()
        refused = None
    except Exception as e:
        refused = str(e).splitlines()[0]
    spark.sql(f"ALTER TABLE {SMALL} WRITE ORDERED BY user_id")
    spark.sql(f"INSERT OVERWRITE {SMALL} SELECT * FROM {SMALL}")
    resorted = measure(SMALL, "user_id = 500")
    one_day = measure(
        SMALL,
        "user_id = 500 AND event_ts >= TIMESTAMP '2026-02-03' "
        "AND event_ts < TIMESTAMP '2026-02-04'",
    )

    assert refused is not None and "binpack" in refused
    assert maintenance.fingerprint(spark, SMALL) == rows_before, "rows unchanged"
    assert resorted["rows"] == unsorted["rows"]
    assert resorted["files opened"] < resorted["files in table"] / 3
    print(f"sorted compaction: refused, {refused!r}")
    pd.DataFrame(
        [
            unsorted | {"layout": "unsorted"},
            resorted | {"layout": "sorted by user_id"},
            one_day | {"layout": "sorted, and one day"},
        ]
    )
    return (resorted,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    The files of one day, before and after. Unsorted, every file spans nearly all the users. Sorted,
    the anonymous events (no `user_id`) come first, in files of their own that a user filter
    always skips, and each of the other files holds a slice of the users.
    """)


@app.cell
def _(day_bounds, mo, resorted, unsorted_bounds):
    assert resorted
    mo.hstack(
        [
            mo.vstack([mo.md("**unsorted**"), unsorted_bounds]),
            mo.vstack([mo.md("**sorted by `user_id`**"), day_bounds()]),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## What to take away

    | layout | skips files for filters on | guaranteed? | costs |
    | --- | --- | --- | --- |
    | partition | that column, exactly | yes, writes split by it | a file per partition per write |
    | min/max per file | any column | no: only as good as the data's order | nothing, always there |
    | sort order | the sort column | for writes after it is set | a sort in every write |

    - **Partition by what readers filter on, with few values:** a day, not a user. By user,
      a daily load would write a file per user.
    - **A sort order acts on new writes only.** A daily `MERGE` is a small file anyway, so it
      helps inside the file and in the next rewrite; old files stay as they were until
      rewritten. On Spark, `rewrite_data_files` with `strategy => 'sort'` does that in place.
    - **One column sorts well.** For two independent columns the usual tool is Z-ordering,
      which Sail does not offer yet.
    - The namespace stays until the next run of this notebook.
    """)


if __name__ == "__main__":
    app.run()
