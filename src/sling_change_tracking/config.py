"""The spec for one Change Tracking stream: the source table, its columns and where it lands."""

import re
from collections.abc import Sequence
from dataclasses import dataclass, replace

import dagster as dg

# Plain identifiers only. Config values are interpolated into SQL, so anything else is rejected.
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _check_identifier(value: str, what: str) -> str:
    if not _IDENTIFIER.match(value):
        raise ValueError(f"Invalid {what} {value!r}: use letters, digits and underscores only.")
    return value


@dataclass(frozen=True)
class ChangeTrackedTable:
    """One SQL Server table with Change Tracking enabled, and where it lands in the target.

    ChangeTrackingComponent builds one for each Change Tracking stream in a replication.yaml.
    SqlServerChangeTracking's methods take one, so a subclass of it can read any field.

        table:          source table as "schema.table", e.g. "dbo.JOBS" (the stream name)
        primary_key:    the table's primary key columns, e.g. ["id", "job_date"]
        columns:        non-key columns to replicate, or None to read them from the table on
                        each run (the stream's `select` is missing, `*`, or only exclusions)
        source_conn:    Sling connection name for SQL Server (the replication's `source`)
        target_conn:    Sling connection name for the target (the replication's `target`)
        target_object:  target table (the stream's `object`)
        asset_key:      Dagster asset key
        exclude:        columns to leave out when `columns` is None (from `select: [-col, ...]`)

    Call `resolve(available)` with the table's columns to get a spec whose `columns` is set.
    """

    table: str
    primary_key: tuple[str, ...]
    columns: tuple[str, ...] | None
    source_conn: str
    target_conn: str
    target_object: str
    asset_key: dg.AssetKey
    exclude: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        # Accept lists from callers but store tuples so the spec stays immutable.
        object.__setattr__(self, "primary_key", tuple(self.primary_key))
        if self.columns is not None:
            object.__setattr__(self, "columns", tuple(self.columns))
        object.__setattr__(self, "exclude", tuple(self.exclude))

        schema, _, name = self.table.partition(".")
        if not name:
            raise ValueError(f"table must be 'schema.table', got {self.table!r}")
        _check_identifier(schema, "schema")
        _check_identifier(name, "table name")

        if not self.primary_key:
            raise ValueError(f"{self.table}: primary_key must list at least one column")
        for column in (*self.primary_key, *(self.columns or ())):
            _check_identifier(column, "column")
        keys = {column.lower() for column in self.primary_key}
        overlap = [column for column in self.columns or () if column.lower() in keys]
        if overlap:
            raise ValueError(f"{self.table}: columns repeat primary key columns {sorted(overlap)}")

        if self.exclude:
            if self.columns is not None:
                raise ValueError(f"{self.table}: give either columns or exclude, not both")
            excluded_keys = [column for column in self.exclude if column.lower() in keys]
            if excluded_keys:
                raise ValueError(
                    f"{self.table}: select excludes primary key columns {excluded_keys}; "
                    "key columns are always replicated"
                )

    @property
    def is_resolved(self) -> bool:
        """True when the columns are known; False when they're read from the table on each run."""
        return self.columns is not None

    def resolve(self, available: Sequence[str]) -> "ChangeTrackedTable":
        """This spec with `columns` filled in from the table's columns, in the table's order.

        Names match case-insensitively and keep the table's casing. Key columns are left out of
        `columns` (they're always replicated) and excluded columns are dropped.
        Raises ValueError, listing the available columns, if an excluded or key column is missing.
        """
        if self.is_resolved:
            return self
        by_name = {column.lower(): column for column in available}
        listing = ", ".join(available) or "(none)"

        missing_keys = [column for column in self.primary_key if column.lower() not in by_name]
        if missing_keys:
            raise ValueError(
                f"{self.table}: primary_key columns {missing_keys} are not in the table. "
                f"Available columns: {listing}"
            )
        missing = [column for column in self.exclude if column.lower() not in by_name]
        if missing:
            raise ValueError(
                f"{self.table}: select excludes columns {missing} that are not in the table. "
                f"Available columns: {listing}"
            )

        skip = {column.lower() for column in (*self.primary_key, *self.exclude)}
        columns = [column for column in available if column.lower() not in skip]
        for column in columns:
            if not _IDENTIFIER.match(column):
                raise ValueError(
                    f"{self.table}: column {column!r} has characters other than letters, digits and "
                    f"underscores, which isn't supported. Leave it out with select: ['-{column}']"
                )
        return replace(self, columns=tuple(columns), exclude=())

    @property
    def schema_name(self) -> str:
        return self.table.partition(".")[0]

    @property
    def table_name(self) -> str:
        return self.table.partition(".")[2]

    @property
    def pool(self) -> str:
        """Dagster concurrency pool, one per table."""
        return f"change_tracking_{self.schema_name}_{self.table_name}".lower()


def parse_select(select, where: str) -> tuple[list[str] | None, list[str]]:
    """A stream's Sling `select`, as (columns, exclude).

        missing, "*" or ["*"]   -> (None, [])         every column, read from the table on each run
        [a, b]                  -> ([a, b], [])        exactly these (plus the key)
        [-x, -y]                -> (None, [x, y])      every column except these

    Raises ValueError, naming the stream (`where`), for any other shape.
    """
    if select is None or select == "*":
        return None, []
    if isinstance(select, str):
        select = [select]
    if not isinstance(select, list) or not all(isinstance(item, str) and item for item in select):
        raise ValueError(f"{where}: select must be a list of column names")
    if select == ["*"]:
        return None, []
    if "*" in select:
        raise ValueError(f"{where}: select can't mix '*' with column names; use [-col, ...] to exclude")
    excluded = [item for item in select if item.startswith("-")]
    if not excluded:
        return select, []
    if len(excluded) != len(select):
        raise ValueError(
            f"{where}: select can't mix included and excluded (-) columns; "
            "list only the columns to keep, or only the columns to leave out"
        )
    names = [item[1:].strip() for item in excluded]
    if not all(names):
        raise ValueError(f"{where}: select has a '-' with no column name after it")
    return None, names
