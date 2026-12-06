"""Print the SQL this package would run, for review or for running by hand in SSMS.

    python -m sling_change_tracking preview defs.yaml
    python -m sling_change_tracking preview defs.yaml --table dbo.JOBS --last-version 100 --current-version 120
    python -m sling_change_tracking dba-setup defs.yaml --user svc_sling

CONFIG is the defs.yaml of a ChangeTrackingComponent. Only its Change Tracking streams are used.

Nothing is executed; this only prints.
"""

import argparse
from dataclasses import replace

from .component import load_component_tables
from .config import ChangeTrackedTable
from .source import SqlServerChangeTracking


# Stands in for the columns read from the table at run time; preview doesn't connect to SQL Server.
PLACEHOLDER_COLUMN = "__columns_read_at_run_time__"


def _preview(specs: list[ChangeTrackedTable], last_version: int, current_version: int) -> None:
    source = SqlServerChangeTracking()
    for spec in specs:
        print(f"-- ===== {spec.table} -> {spec.target_object}")
        if not spec.is_resolved:
            excluding = f", except {', '.join(spec.exclude)}" if spec.exclude else ""
            print(
                f"-- columns: every column{excluding}, read from INFORMATION_SCHEMA at run time; "
                f"[{PLACEHOLDER_COLUMN}] stands in for them below"
            )
            spec = replace(spec, columns=(PLACEHOLDER_COLUMN,), exclude=())
        print(f"-- snapshot (first run / full reload), as of version {current_version}")
        print(source.snapshot_sql(spec, current_version).strip(), end=";\n\n")
        print(f"-- changes after version {last_version}, up to {current_version}")
        print(source.changes_sql(spec, last_version, current_version).strip(), end=";\n\n")


def _dba_setup(specs: list[ChangeTrackedTable], user: str, retention_days: int) -> None:
    print("-- Run once per database (skip if Change Tracking is already on):")
    print(
        "-- ALTER DATABASE [<database>] SET CHANGE_TRACKING = ON "
        f"(CHANGE_RETENTION = {retention_days} DAYS, AUTO_CLEANUP = ON);\n"
    )
    for spec in specs:
        table = f"[{spec.schema_name}].[{spec.table_name}]"
        print(f"ALTER TABLE {table} ENABLE CHANGE_TRACKING;")
        print(f"GRANT VIEW CHANGE TRACKING ON {table} TO [{user}];")
        print(f"GRANT SELECT ON {table} TO [{user}];\n")


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m sling_change_tracking")
    commands = parser.add_subparsers(dest="command", required=True)

    preview = commands.add_parser("preview", help="print snapshot and changes SQL per table")
    preview.add_argument("config", help="a ChangeTrackingComponent defs.yaml")
    preview.add_argument("--table", help="only this table, e.g. dbo.JOBS")
    preview.add_argument("--last-version", type=int, default=0)
    preview.add_argument("--current-version", type=int, default=0)

    dba = commands.add_parser("dba-setup", help="print the SQL Server statements a DBA must run")
    dba.add_argument("config", help="a ChangeTrackingComponent defs.yaml")
    dba.add_argument("--user", required=True, help="the login Sling connects as")
    dba.add_argument("--retention-days", type=int, default=14)

    args = parser.parse_args()
    try:
        specs = load_component_tables(args.config)
    except ValueError as error:
        parser.error(str(error))

    if args.command == "preview":
        if args.table:
            specs = [s for s in specs if s.table.lower() == args.table.lower()]
            if not specs:
                parser.error(f"table {args.table!r} is not in {args.config}")
        _preview(specs, args.last_version, args.current_version)
    else:
        _dba_setup(specs, args.user, args.retention_days)


if __name__ == "__main__":
    main()
