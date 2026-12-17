# pyspark-iceberg-maintenance

Loads a web shop's daily click event files into Apache Iceberg tables with PySpark, and keeps
the tables healthy. Bronze keeps each file as it came; silver keeps each event once, loaded by
`MERGE INTO`. Late events make every daily load write small files into several partitions of
silver, and compaction, snapshot expiry and orphan cleanup put the table back in shape. Two
more notebooks look at how the table is laid out: which files a query opens, and how its
schema and partitioning change without rewriting the files.

The PySpark code runs on [Sail](https://github.com/lakehq/sail), a Spark Connect server
written in Rust, with no JVM: the client is plain PySpark (`pyspark-client`). The tables live
in Apache Polaris, an Iceberg REST catalog, with their files in Garage (S3). DuckDB reads them
through the same catalog. The event files come from
[clickstream-gen](https://github.com/jjabuk/clickstream-gen), with the dirt real deliveries
have: duplicates, late events, client clocks that run fast, and a field that appears on
2026-02-01.

Read the notebooks without running anything, run and exported to HTML by `make export`:
[daily files to a clean silver table](https://jjabuk.github.io/pyspark-iceberg-maintenance/01_files_to_silver.html),
[late events and table maintenance](https://jjabuk.github.io/pyspark-iceberg-maintenance/02_late_events_and_maintenance.html),
[which files a query never opens](https://jjabuk.github.io/pyspark-iceberg-maintenance/03_file_pruning_and_sort_order.html),
[schema and partition evolution](https://jjabuk.github.io/pyspark-iceberg-maintenance/04_schema_and_partition_evolution.html).

```bash
make up            # Garage, Polaris and Sail in Docker; the bucket and the catalog created
make data          # 2026-01-25..2026-02-07 as daily JSONL files, into data/
make load          # every day into bronze, then MERGE into silver (~10 s)
make health        # files, partitions and snapshots of both tables
make maintain      # compact silver, expire its old snapshots
make nb            # the notebooks: every step, each claim an assert
```

`make load DATE=2026-02-03` loads one day; loading a day again changes nothing.

## The notebooks

1. **`01_files_to_silver.py`** loads four days. A day's file has the same event twice;
   bronze keeps it as it came, in a partition per arrival day that a reload replaces; silver
   keeps each event once, including a copy that arrives the next day; `utm_campaign` becomes
   a column of both tables; DuckDB counts in silver exactly the distinct events of the files.
2. **`02_late_events_and_maintenance.py`** loads two weeks and shows what late events do:
   each day's file touches three or four partitions, so silver ends with 46 files in 17
   partitions and a snapshot per load. It reads the first day back with time travel, then
   compacts (17 files), expires snapshots (43 old files deleted, time travel to the first day
   fails) and looks for orphan files.
3. **`03_file_pruning_and_sort_order.py`** counts the files each query opens, from
   `EXPLAIN ANALYZE`. A filter on the event date opens one partition of silver (3 of 46
   files); in bronze, partitioned by arrival day, late events make the same filter open the
   files of three arrival days. One user's events open nearly every file, until the table
   has a sort order by `user_id` and is rewritten with it: then a fraction of them.
4. **`04_schema_and_partition_evolution.py`** changes silver without rewriting a file: adds,
   renames and drops columns (the files keep their field IDs, DuckDB reads every state like
   Sail), refuses a delivery with an unknown field, and switches a table from month to day
   partitions; one query then prunes both specs, until a rewrite moves the old files.

Each notebook writes to a namespace of its own, made fresh on every run, so it never touches
the stack's `bronze.events` and `silver.events`.

## Choices worth knowing

- **Silver is partitioned by the day an event happened** (`days(event_ts)`), the way readers
  filter. That is what makes late events costly: a daily load writes into every partition its
  events touch. Partitioned by arrival day instead, silver would get one file a day and
  nothing to compact, and every reader of one event date would open several partitions.
- **Bronze replaces a day's partition** (`overwritePartitions()`), so a reload or a corrected
  delivery never doubles the rows. Silver's `MERGE` deduplicates the day first: two copies of
  a new event are both "not matched", and MERGE alone would insert both.
- **The procedures' defaults do nothing on a young table.** `rewrite_data_files` skips a
  partition with fewer than 5 files (`min-input-files`), `expire_snapshots` keeps 5 days of
  snapshots, and `remove_orphan_files` refuses a cutoff under 24 hours. Notebook 02 shows
  each default first, then the settings that act. `make maintain` keeps only the last
  snapshot so the effect is visible; a production table keeps days of history.
- **Sail, like Spark, writes a file per parallel task**, so one day's file becomes several
  files in bronze (8 on a machine with 8 cores for Docker). Compaction handles bronze too. On
  Sail, `coalesce(1)` and `repartition(1)` before the write do not change that.
- **Polaris and Garage without STS.** Garage cannot hand out temporary credentials, so the
  catalog is created with `stsUnavailable` and every client signs with its own S3 key. Sail
  takes a Polaris token only from a file; the `polaris-token` service writes a fresh one
  every 5 minutes.
- **A sort order applies to new writes.** Re-sorting old files is a compaction with
  `strategy => 'sort'` on Spark; Sail 0.8's `rewrite_data_files` supports only binpack, so
  notebook 03 rewrites the table onto itself with `INSERT OVERWRITE`, which writes sorted.
- **What Sail 0.8 does not do:** `spark.version` fails (the server looks for a `pyspark` it
  does not have) and `SHOW CREATE TABLE` is not supported; the metadata tables (`.files`,
  `.snapshots`, `.history`) answer the same questions. The client code is plain PySpark and
  Spark SQL; running it on a Spark 4 Connect server with the Iceberg runtime is not tested
  here.

The other repositories of the course write the same kind of tables differently: PyIceberg
with write-audit-publish ([iceberg-wap](https://github.com/jjabuk/iceberg-wap)) and Kafka
Connect ([kafka-to-iceberg](https://github.com/jjabuk/kafka-to-iceberg)), both on the
Lakekeeper catalog. This one uses Polaris.

## Running it locally

- **Ports.** Garage's S3 API is on 3930, Polaris on 8193, Sail on 50061. The stack runs next
  to the other repositories of the course.
- **The Sail image** is `python:3.12-slim` with `pysail` 0.8.0 (`infra/sail/Dockerfile`);
  `make up` builds it the first time.
- **Sail reads the files itself:** `data/` is mounted into its container at `/data`, so paths
  in the PySpark code are the server's (`/data/clickstream/dt=.../events.jsonl`).

`make down` stops the stack and keeps its data; `make reset` deletes the tables and the
catalog.

## Layout

```
infra/                 Garage, Polaris (catalog setup) and the Sail image
src/pyspark_iceberg_maintenance/
                       tables (bronze, silver, MERGE), maintenance (the procedures),
                       layout (files a query opens, field IDs), spark (the session),
                       reader (DuckDB), scratch (namespaces), CLI
notebooks/             marimo notebooks, plain .py files
docs/                  the notebooks run and exported to HTML (make export), served by GitHub Pages
tests/                 unit tests; tests/integration needs the running stack and the files
```

`tests/integration/test_pipeline.py` checks silver against the files with DuckDB: every
event once, a reloaded day changes nothing, and maintenance keeps the rows while it shrinks
the table to one file per partition and one snapshot.
