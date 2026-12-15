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
    # Can silver change without rewriting its files?

    *pyspark-iceberg-maintenance · PySpark, Sail, Apache Iceberg, Apache Polaris, Garage, DuckDB*

    Tables change: the source adds a field, a column gets a better name, a column turns out
    to be useless, a table partitioned by month gets big enough that days would prune better.
    In a folder of Parquet files each of these means rewriting every file. In Iceberg they
    change only the metadata. This notebook loads two weeks, makes each change on silver, and
    checks that the files stay as they were. Each claim below is an `assert`.

    **What it shows**

    1. **Columns have IDs, and files are read by ID.** The catalog and the Parquet files
       agree on them.
    2. **A new field rewrites no file.** The files written before `utm_campaign` existed do
       not have it; their rows read it as null.
    3. **A renamed column keeps its ID:** the files still use the old name, and nothing breaks.
    4. **A dropped column stays dropped.** Added back under the same name, it gets a new ID,
       and the old values, still in the files, do not return.
    5. **A delivery with a field the table lacks is refused**, until someone decides to add it.
    6. **Another engine reads the changed table the same way.**
    7. **Partitions evolve too.** Switched from months to days, old files keep their month
       partitions, new files get day partitions, and one query prunes both.
    8. **Old files move only when asked:** a rewrite puts every file under the day spec.

    *Run it yourself:* `make up`, `make data`, then `make nb`. The notebook writes to a
    namespace of its own, made fresh on every run; it takes about fifteen seconds.
    """)


@app.cell
def _():
    import datetime as dt

    import pandas as pd
    from pyspark.sql import functions as F

    from pyspark_iceberg_maintenance import layout, maintenance, scratch, tables
    from pyspark_iceberg_maintenance.env import stack_env
    from pyspark_iceberg_maintenance.reader import lakehouse_duckdb
    from pyspark_iceberg_maintenance.spark import session

    env = stack_env()
    spark = session(env)
    duck = lakehouse_duckdb(env)
    NS = scratch.fresh_namespace(spark, "nb04")
    T = tables.Tables.in_namespace(NS)
    WEEK1 = tables.days(dt.date(2026, 1, 25), dt.date(2026, 1, 31))
    WEEK2 = tables.days(dt.date(2026, 2, 1), dt.date(2026, 2, 7))
    for _day in WEEK1 + WEEK2:
        tables.load_day(spark, T, _day)

    def schema(table: str) -> pd.DataFrame:
        """The table's columns as the catalog stores them, each with its field ID."""
        return pd.DataFrame(layout.field_ids(env, table), columns=["id", "name", "type"])

    def in_file(path: str) -> pd.DataFrame:
        """The columns written inside one Parquet file, with the field ID of each."""
        return duck.sql(
            f"SELECT name, field_id AS id FROM parquet_schema('{path}') WHERE field_id IS NOT NULL"
        ).df()

    def a_file(table: str, where: str) -> str:
        return spark.sql(
            f"SELECT file_path FROM {table}.files WHERE {where} ORDER BY file_path LIMIT 1"
        ).first()[0]

    print(f"two weeks in {T.bronze} and {T.silver}")
    return (
        F,
        NS,
        T,
        WEEK1,
        WEEK2,
        a_file,
        duck,
        in_file,
        layout,
        lakehouse_duckdb,
        maintenance,
        pd,
        schema,
        spark,
        tables,
        env,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Part A · Schema evolution

    ## 1. Every column has an ID

    Iceberg gives each column a numeric **field ID**. The catalog keeps the schema with the
    IDs; every Parquet file stores the ID next to each column's name; and engines read a file
    by ID, not by name. Everything in this part follows from that. Silver's schema in Polaris,
    and the columns inside one of its files:
    """)


@app.cell
def _(T, a_file, in_file, mo, schema):
    silver_v1 = schema(T.silver)
    _file = in_file(a_file(T.silver, "partition.event_ts_day = DATE '2026-02-03'"))
    _ids = dict(zip(silver_v1["name"], silver_v1["id"], strict=True))

    assert all(_ids[n] == i for n, i in zip(_file["name"], _file["id"], strict=True))
    mo.hstack(
        [
            mo.vstack([mo.md("**the catalog**"), silver_v1]),
            mo.vstack([mo.md("**a Parquet file**"), _file]),
        ]
    )
    return (silver_v1,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. A new field rewrites no file

    From 2026-02-01 the events carry `utm_campaign`, and the load added it to both tables with
    `ALTER TABLE ... ADD COLUMNS` (`tables.prepare`). That changed only the metadata: a new
    column with a new ID. Bronze shows it best, because it keeps every day's files as they
    were written. The files of 25 January have no such column, and their rows read it as null;
    the files of 1 February have it.
    """)


@app.cell
def _(T, a_file, in_file, mo, spark):
    _old = in_file(a_file(T.bronze, "partition._arrival_day = DATE '2026-01-25'"))
    _new = in_file(a_file(T.bronze, "partition._arrival_day = DATE '2026-02-01'"))
    _read = spark.sql(
        f"""SELECT _arrival_day, count(*) AS rows_, count(utm_campaign) AS with_campaign
            FROM {T.bronze} WHERE _arrival_day IN (DATE '2026-01-25', DATE '2026-02-01')
            GROUP BY 1 ORDER BY 1"""
    ).toPandas()

    assert "utm_campaign" not in set(_old["name"]) and "utm_campaign" in set(_new["name"])
    assert _read["with_campaign"].tolist()[0] == 0 < _read["with_campaign"].tolist()[1]
    mo.vstack(
        [
            mo.md(f"Columns in a file of 25 January: `{_old['name'].tolist()}`"),
            mo.md(f"Columns in a file of 1 February: `{_new['name'].tolist()}`"),
            _read,
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. A renamed column keeps its ID

    `RENAME COLUMN page_url TO url` changes the name of one field in the metadata. No file is
    touched: they still call the column `page_url`, under the same ID, and Sail reads that ID
    and calls it `url`.
    """)


@app.cell
def _(T, a_file, files_before_rename, in_file, mo, schema, silver_v1, spark):
    spark.sql(f"ALTER TABLE {T.silver} RENAME COLUMN page_url TO url")
    silver_v2 = schema(T.silver)
    _file = in_file(a_file(T.silver, "partition.event_ts_day = DATE '2026-02-03'"))
    _id = int(silver_v1.loc[silver_v1["name"] == "page_url", "id"].iloc[0])
    _files = spark.sql(f"SELECT file_path FROM {T.silver}.files").toPandas()["file_path"]
    _urls = spark.sql(f"SELECT count(url) AS n FROM {T.silver}").first()["n"]

    assert silver_v2.loc[silver_v2["id"] == _id, "name"].item() == "url"
    assert _file.loc[_file["id"] == _id, "name"].item() == "page_url"
    assert set(_files) == files_before_rename, "no file rewritten"
    assert _urls > 0
    mo.vstack(
        [
            mo.md(
                f"Field {_id}: `url` in the catalog, `page_url` in the files; "
                f"{_urls:,} rows read it."
            ),
            silver_v2,
        ]
    )
    return (silver_v2,)


@app.cell
def _(T, spark):
    files_before_rename = set(
        spark.sql(f"SELECT file_path FROM {T.silver}.files").toPandas()["file_path"]
    )
    return (files_before_rename,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. A dropped column stays dropped

    `DROP COLUMN device`, then `ADD COLUMN device`. The new `device` gets a new ID. The files
    still hold the old values, under the old ID, but no column has that ID any more, so every
    row reads null. If files were read by name, the dropped values would come back to life;
    with IDs they cannot.
    """)


@app.cell
def _(T, schema, silver_v2, spark):
    spark.sql(f"ALTER TABLE {T.silver} DROP COLUMN device")
    spark.sql(f"ALTER TABLE {T.silver} ADD COLUMN device STRING")
    silver_v3 = schema(T.silver)
    _old = int(silver_v2.loc[silver_v2["name"] == "device", "id"].iloc[0])
    _new = int(silver_v3.loc[silver_v3["name"] == "device", "id"].iloc[0])
    _devices = spark.sql(f"SELECT count(device) AS n FROM {T.silver}").first()["n"]

    assert _new != _old and _devices == 0
    print(f"device: field {_old} before, field {_new} now; rows with a device: {_devices}")
    return (silver_v3,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. A delivery with a field the table lacks

    The source starts sending a `referrer`. Appending a DataFrame with a column the table does
    not have fails, which is good: nobody decided to add it. With the write option
    `mergeSchema` the writer adds the column first, as an `ADD COLUMN` would.

    This repository decides in code instead: `tables.prepare` adds every new field of a
    day's file to both tables before writing (section 2). That keeps the table in step with
    the source, and a typo in the source becomes a column too; the other choice is an
    explicit schema that drops unknown fields until someone adds them.
    """)


@app.cell
def _(F, T, silver_v3, spark):
    assert "device" in set(silver_v3["name"])  # after section 4
    _row = (
        spark.table(T.silver)
        .limit(1)
        .withColumn("event_id", F.lit("nb04-new"))
        .withColumn("referrer", F.lit("https://search.example/"))
    )
    try:
        _row.writeTo(T.silver).append()
        without_merge = "appended"
    except Exception as e:
        without_merge = "refused: " + str(e).splitlines()[0]
    _row.writeTo(T.silver).option("mergeSchema", "true").append()
    _referrers = spark.sql(f"SELECT count(referrer) AS n FROM {T.silver}").first()["n"]

    assert without_merge.startswith("refused")
    assert _referrers == 1
    print(f"append: {without_merge}")
    print("append with mergeSchema: appended, column `referrer` added")
    return (without_merge,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Another engine reads the changed table the same way

    Field IDs are part of the Iceberg spec, so every engine resolves them alike. DuckDB, on a
    new connection to the same catalog, sees the renamed `url`, the empty `device` and the
    new `referrer`, and counts what Sail counts.
    """)


@app.cell
def _(T, env, lakehouse_duckdb, pd, spark, without_merge):
    assert without_merge  # after section 5
    _sql = (
        "SELECT count(*) AS rows_, count(url) AS url, sum(length(url)) AS url_chars, "
        "count(device) AS device, count(referrer) AS referrer, "
        "count(utm_campaign) AS utm_campaign FROM {}"
    )
    _sail = spark.sql(_sql.format(T.silver)).toPandas()
    _duck = lakehouse_duckdb(env).sql(_sql.format(T.silver)).df()

    assert _sail.astype("int64").equals(_duck.astype("int64"))
    pd.concat([_sail.assign(engine="Sail"), _duck.assign(engine="DuckDB")])
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Part B · Partition evolution

    ## 7. From months to days, without rewriting

    Suppose silver had been created partitioned by month, `months(event_ts)`, and loaded for a
    week. Queries ask for one day, and a month partition holds a file of every daily load:
    min/max on `event_ts` skips some of them, but nothing guarantees it, since late events
    widen the files' ranges.

    `REPLACE PARTITION FIELD event_ts_month WITH days(event_ts)` adds a second **partition
    spec**. The files already written keep the old one (spec 0, a folder per month); new
    writes use the new one (spec 1, a folder per day). Nothing is rewritten. The second week
    is loaded after the switch; its late events for 31 January go into a day folder, next to
    January's month folder.
    """)


@app.cell
def _(NS, T, WEEK1, WEEK2, layout, pd, spark, tables):
    M = tables.Tables(T.bronze, f"lakehouse.{NS}.silver_by_month")
    tables.prepare(
        spark,
        M,
        [c for c in spark.table(T.bronze).columns if c != tables.ARRIVAL],
        silver_partition="months(event_ts)",
    )
    for _day in WEEK1:
        tables.load_day(spark, M, _day)

    def month_files() -> pd.DataFrame:
        return spark.sql(
            f"""SELECT spec_id, regexp_extract(file_path, 'data/(.*)/[^/]+$', 1) AS folder,
                       count(*) AS files, sum(record_count) AS rows_
                FROM {M.silver}.files GROUP BY 1, 2 ORDER BY 1, 2"""
        ).toPandas()

    def on_day(day: str) -> dict:
        sql = (
            f"SELECT count(*) AS n, sum(length(page_url)) FROM {M.silver} "
            f"WHERE date(event_ts) = DATE '{day}'"
        )
        return {
            "day": day,
            "rows": spark.sql(sql).first()["n"],
            "files opened": layout.files_opened(spark, sql),
        }

    _by_month = month_files()
    _january = int(_by_month.loc[_by_month["folder"] == "event_ts_month=2026-01", "files"].item())
    _jan28 = on_day("2026-01-28")
    _switch = f"ALTER TABLE {M.silver} REPLACE PARTITION FIELD event_ts_month WITH days(event_ts)"
    spark.sql(_switch)
    for _day in WEEK2:
        tables.load_day(spark, M, _day)

    assert 1 <= _jan28["files opened"] < _january, "min/max skip some of the month's files"
    print(
        f"week 1, by month: a query for 2026-01-28 opens {_jan28['files opened']} of the "
        f"{_january} files of January"
    )
    month_files()
    return M, month_files, on_day


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    One query, two specs. For 31 January the engine prunes the old files by month (and
    min/max) and the new ones by day, and opens files of both kinds. 3 February is in new
    files only, and opens just its day's files.
    """)


@app.cell
def _(M, month_files, on_day, pd, spark):
    _jan31 = on_day("2026-01-31")
    _feb03 = on_day("2026-02-03")
    _feb03_files = spark.sql(
        f"SELECT count(*) AS n FROM {M.silver}.files "
        f"WHERE partition.event_ts_day = DATE '2026-02-03'"
    ).first()["n"]
    _specs_for_jan31 = spark.sql(
        f"""SELECT DISTINCT spec_id FROM {M.silver}.files
            WHERE readable_metrics.event_ts.lower_bound < TIMESTAMP '2026-02-01'
              AND readable_metrics.event_ts.upper_bound >= TIMESTAMP '2026-01-31'"""
    ).toPandas()["spec_id"]

    assert set(month_files()["spec_id"]) == {0, 1}
    assert set(_specs_for_jan31) == {0, 1}, "31 January lives under both specs"
    assert _feb03["files opened"] == _feb03_files
    mixed = pd.DataFrame([_jan31, _feb03])
    mixed
    return (mixed,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 8. Old files move only when asked

    Old files stay under their spec until something rewrites them. Compaction writes with the
    current spec, and the option `rewrite-all` makes it rewrite every file, not only small
    ones. Afterwards every file is in a day folder, but a day can still have two files: the
    rewrite works file group by file group, and the old month files and the new day files
    were in different groups. An ordinary compaction afterwards (from 2 files up, as in
    notebook 02) leaves one file per day, and each day opens one file. The rows stay the same.

    On a large table this is a real rewrite, best run a partition at a time, or never: the
    mixed state is correct, just pruned more coarsely for the old data.
    """)


@app.cell
def _(M, NS, maintenance, mixed, mo, month_files, on_day, pd, spark):
    def _rewrite(option: str, value: str) -> None:
        spark.sql(
            f"""CALL lakehouse.system.rewrite_data_files(table => '{NS}.silver_by_month',
                options => map('{option}', '{value}'))"""
        ).collect()

    _before = maintenance.fingerprint(spark, M.silver)
    _rewrite("rewrite-all", "true")
    _files = month_files()
    _after_rewrite = [on_day(d) for d in mixed["day"]]
    _rewrite("min-input-files", "2")
    _after = [on_day(d) for d in mixed["day"]]

    assert (_files["spec_id"] == 1).all(), "every file under the day spec"
    assert [r["files opened"] for r in _after] == [1, 1], "one file per day"
    assert [r["rows"] for r in _after] == mixed["rows"].tolist()
    assert maintenance.fingerprint(spark, M.silver) == _before, "rows unchanged"
    mo.vstack(
        [
            _files,
            pd.concat(
                [
                    mixed.assign(stage="months, then days"),
                    pd.DataFrame(_after_rewrite).assign(stage="after rewrite-all"),
                    pd.DataFrame(_after).assign(stage="after compaction"),
                ]
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## What to take away

    | change | rewrites files? | old files read as |
    | --- | --- | --- |
    | `ADD COLUMN` | no | null in the new column |
    | `RENAME COLUMN` | no | the same field ID, under the new name |
    | `DROP COLUMN`, then add it again | no | null: the dropped values are gone for good |
    | append with a column the table lacks | no | refused: `mergeSchema`, or `ADD COLUMN` first |
    | a new partition spec | no | pruned by their old spec |
    | `rewrite_data_files` with `rewrite-all` | yes | moved to the current spec |

    Types can change too, but only by widening (`INT` to `BIGINT`, `FLOAT` to `DOUBLE`, a
    longer `DECIMAL`): every old value must still fit, because the old files are not
    rewritten. Narrowing, or a change of kind, is refused.

    The rule behind the table: Iceberg changes the description of the data, never the data,
    unless asked for a rewrite. That makes these changes cheap, and it is why every engine
    reading the table, Sail and DuckDB here, must follow the same spec.

    The namespace stays until the next run of this notebook.
    """)


if __name__ == "__main__":
    app.run()
