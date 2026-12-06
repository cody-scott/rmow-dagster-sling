"""Print the SQL this package would run, for review or for running by hand in SSMS.

    python -m sling_change_tracking preview tables.yaml
    python -m sling_change_tracking preview tables.yaml --table dbo.JOBS --last-version 100 --current-version 120
    python -m sling_change_tracking dba-setup tables.yaml --user svc_sling

CONFIG is a tables.yaml, or a defs.yaml for ChangeTrackingComponent.

Nothing is executed; this only prints.
"""

import argparse
from pathlib import Path

import yaml

from .component import load_component_tables
from .config import ChangeTrackedTable, load_tables
from .source import SqlServerChangeTracking


def _preview(specs: list[ChangeTrackedTable], last_version: int, current_version: int) -> None:
    source = SqlServerChangeTracking()
    for spec in specs:
        print(f"-- ===== {spec.table} -> {spec.target_object}  (asset {spec.asset_key.to_user_string()})")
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


def _load_specs(path: str) -> list[ChangeTrackedTable]:
    data = yaml.safe_load(Path(path).read_text()) or {}
    if "attributes" in data:  # a component defs.yaml
        return load_component_tables(path)
    return load_tables(path)


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m sling_change_tracking")
    commands = parser.add_subparsers(dest="command", required=True)

    preview = commands.add_parser("preview", help="print snapshot and changes SQL per table")
    preview.add_argument("config", help="tables.yaml, or a ChangeTrackingComponent defs.yaml")
    preview.add_argument("--table", help="only this table, e.g. dbo.JOBS")
    preview.add_argument("--last-version", type=int, default=0)
    preview.add_argument("--current-version", type=int, default=0)

    dba = commands.add_parser("dba-setup", help="print the SQL Server statements a DBA must run")
    dba.add_argument("config", help="tables.yaml, or a ChangeTrackingComponent defs.yaml")
    dba.add_argument("--user", required=True, help="the login Sling connects as")
    dba.add_argument("--retention-days", type=int, default=14)

    args = parser.parse_args()
    specs = _load_specs(args.config)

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
