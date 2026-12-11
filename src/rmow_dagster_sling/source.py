"""SQL Server Change Tracking: version lookups and the SQL Sling runs against the source.

Every replicated row gets two extra columns:
    change_op       'I' insert, 'U' update, 'D' delete (snapshot rows are 'I')
    change_version  the CT version of the change (snapshot rows: the version the snapshot starts from)
"""

from textwrap import dedent
from typing import NamedTuple

import dagster as dg
from sling import Connection

from .config import ChangeTrackedTable

CHANGE_OP_COLUMN = "change_op"
CHANGE_VERSION_COLUMN = "change_version"


def _query(conn: str, sql: str) -> list[dict]:
    """Run `sql` on the source and return every row.

    `limit=0` turns off the CLI's default 100-row cap. Without it Sling wraps the
    query in `select top 100 * from (...)`, which drops columns past the 100th
    and doesn't guarantee the inner `order by`.
    """
    return Connection(conn).exec(sql, limit=0)


class ChangeTrackingVersions(NamedTuple):
    current: int    # latest committed change in the database
    min_valid: int  # oldest version still retained for this table


class SqlServerChangeTracking:
    """Reads Change Tracking from SQL Server.

    Subclass and override these methods to support another dialect, or to fake
    the source in tests.
    """

    def get_versions(self, spec: ChangeTrackedTable) -> ChangeTrackingVersions:
        rows = _query(spec.source_conn, f"""
            select
                CHANGE_TRACKING_CURRENT_VERSION()                              as current_version,
                CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('{spec.table}'))   as min_valid_version
        """)
        row = {name.lower(): value for name, value in rows[0].items()}

        if row["current_version"] in (None, "") or row["min_valid_version"] in (None, ""):
            raise dg.Failure(
                f"Change Tracking is not enabled on {spec.table}, "
                "or the Sling user lacks VIEW CHANGE TRACKING permission, "
                "or the connection URL points at the wrong database (use ?database=<name>)."
            )
        return ChangeTrackingVersions(int(row["current_version"]), int(row["min_valid_version"]))

    def get_columns(self, spec: ChangeTrackedTable) -> list[str]:
        """The table's column names, in table order. Called only when `select` doesn't list them."""
        rows = _query(spec.source_conn, f"""
            select COLUMN_NAME as column_name
            from INFORMATION_SCHEMA.COLUMNS
            where TABLE_SCHEMA = '{spec.schema_name}' and TABLE_NAME = '{spec.table_name}'
            order by ORDINAL_POSITION
        """)
        return [str(next(v for k, v in row.items() if k.lower() == "column_name")) for row in rows]

    def snapshot_sql(self, spec: ChangeTrackedTable, current_version: int) -> str:
        """Every row in the table, stamped with the version the snapshot starts from."""
        _require_columns(spec)
        columns = _column_list("t", [*spec.primary_key, *spec.columns])
        return dedent(f"""
            select
                {columns},
                cast('I' as varchar(1)) as {CHANGE_OP_COLUMN},
                cast({current_version} as bigint) as {CHANGE_VERSION_COLUMN}
            from {_table(spec)} as t
        """).strip()

    def changes_sql(self, spec: ChangeTrackedTable, last_version: int, current_version: int) -> str:
        """Rows changed after `last_version`, up to and including `current_version`.

        - Keys come from the change table, so deleted rows still appear
          (change_op = 'D', data columns null, because the left join finds nothing).
        - Changes newer than `current_version` are left for the next run, which starts there.
        """
        _require_columns(spec)
        key_columns = _column_list("changes", spec.primary_key)
        data_columns = _column_list("t", spec.columns)
        join_on = "\n                and ".join(f"t.[{c}] = changes.[{c}]" for c in spec.primary_key)
        select_list = f"{key_columns},\n                {data_columns}" if spec.columns else key_columns
        return dedent(f"""
            select
                {select_list},
                cast(changes.SYS_CHANGE_OPERATION as varchar(1)) as {CHANGE_OP_COLUMN},
                changes.SYS_CHANGE_VERSION                       as {CHANGE_VERSION_COLUMN}
            from CHANGETABLE(CHANGES {_table(spec)}, {last_version}) as changes
            left join {_table(spec)} as t
                on {join_on}
            where changes.SYS_CHANGE_VERSION <= {current_version}
        """).strip()


def _require_columns(spec: ChangeTrackedTable) -> None:
    if not spec.is_resolved:
        raise ValueError(f"{spec.table}: columns aren't known yet; call spec.resolve(get_columns(spec)) first")


def _table(spec: ChangeTrackedTable) -> str:
    return f"[{spec.schema_name}].[{spec.table_name}]"


def _column_list(alias: str, columns) -> str:
    return ",\n                ".join(f"{alias}.[{c}]" for c in columns)
