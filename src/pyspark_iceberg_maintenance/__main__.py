"""Command line: load days into bronze and silver, look at a table, maintain it.

python -m pyspark_iceberg_maintenance load --from 2026-01-25 --to 2026-02-07
python -m pyspark_iceberg_maintenance load --date 2026-02-03
python -m pyspark_iceberg_maintenance health
python -m pyspark_iceberg_maintenance maintain
"""

import argparse
import datetime as dt

from pyspark_iceberg_maintenance import maintenance, tables
from pyspark_iceberg_maintenance.env import stack_env
from pyspark_iceberg_maintenance.spark import session


def _date(value: str) -> dt.date:
    return dt.date.fromisoformat(value)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="pyspark-iceberg-maintenance")
    sub = parser.add_subparsers(dest="command", required=True)
    load = sub.add_parser("load", help="load days into bronze and MERGE them into silver")
    load.add_argument("--date", type=_date)
    load.add_argument("--from", dest="first", type=_date)
    load.add_argument("--to", dest="last", type=_date)
    sub.add_parser("health", help="files, partitions and snapshots of both tables")
    sub.add_parser("maintain", help="compact silver and expire its old snapshots")
    args = parser.parse_args(argv)

    spark = session(stack_env())
    t = tables.Tables()
    if args.command == "load":
        if args.date:
            days = [args.date]
        elif args.first and args.last:
            days = tables.days(args.first, args.last)
        else:
            parser.error("load needs --date, or --from and --to")
        for day in days:
            r = tables.load_day(spark, t, day)
            added = f", new columns {r.new_columns}" if r.new_columns else ""
            print(f"{day}: bronze {r.bronze_rows} rows, silver +{r.silver_inserted}{added}")
    elif args.command == "health":
        for name in (t.bronze, t.silver):
            h = maintenance.health(spark, name)
            print(
                f"{name}: {h.files} files in {h.partitions} partitions, "
                f"avg {h.avg_kb:.0f} KB, {h.snapshots} snapshots"
            )
    else:
        r = maintenance.maintain(spark, t.silver)
        print(f"before: {r['before']}")
        print(
            f"rewrote {r['rewritten']} files into {r['added']}; "
            f"expiring snapshots deleted {r['deleted_files']} files"
        )
        print(f"after:  {r['after']}")


if __name__ == "__main__":
    main()
