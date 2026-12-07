"""Print the SQL Server statements a DBA runs to set up Change Tracking for this package.

    python -m rmow_dagster_sling dba-setup defs.yaml --user svc_sling

CONFIG is the defs.yaml of a SlingReplicationCollectionComponent. Only its Change Tracking streams are used.

Nothing is executed; this only prints.
"""

import argparse

from .component import load_component_tables
from .config import ChangeTrackedTable


def _dba_setup(specs: list[ChangeTrackedTable], user: str, retention_days: int) -> None:
    print("-- Run once per database (skip if Change Tracking is already on).")
    print("-- Keep retention well above the longest outage you expect; see docs/change-tracking/operations.md.")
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
    parser = argparse.ArgumentParser(prog="python -m rmow_dagster_sling")
    commands = parser.add_subparsers(dest="command", required=True)

    dba = commands.add_parser("dba-setup", help="print the SQL Server statements a DBA must run")
    dba.add_argument("config", help="a SlingReplicationCollectionComponent defs.yaml")
    dba.add_argument("--user", required=True, help="the login Sling connects as")
    dba.add_argument("--retention-days", type=int, default=14)

    args = parser.parse_args()
    try:
        specs = load_component_tables(args.config)
    except ValueError as error:
        parser.error(str(error))
    _dba_setup(specs, args.user, args.retention_days)


if __name__ == "__main__":
    main()
