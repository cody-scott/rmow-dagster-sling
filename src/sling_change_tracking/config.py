"""The spec for one Change Tracking stream: the source table, its columns and where it lands."""

import re
from dataclasses import dataclass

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
        columns:        non-key columns to replicate (from the stream's `select`)
        source_conn:    Sling connection name for SQL Server (the replication's `source`)
        target_conn:    Sling connection name for the target (the replication's `target`)
        target_object:  target table (the stream's `object`)
        asset_key:      Dagster asset key
    """

    table: str
    primary_key: tuple[str, ...]
    columns: tuple[str, ...]
    source_conn: str
    target_conn: str
    target_object: str
    asset_key: dg.AssetKey

    def __post_init__(self) -> None:
        # Accept lists from callers but store tuples so the spec stays immutable.
        object.__setattr__(self, "primary_key", tuple(self.primary_key))
        object.__setattr__(self, "columns", tuple(self.columns))

        schema, _, name = self.table.partition(".")
        if not name:
            raise ValueError(f"table must be 'schema.table', got {self.table!r}")
        _check_identifier(schema, "schema")
        _check_identifier(name, "table name")

        if not self.primary_key:
            raise ValueError(f"{self.table}: primary_key must list at least one column")
        for column in (*self.primary_key, *self.columns):
            _check_identifier(column, "column")
        overlap = set(self.primary_key) & set(self.columns)
        if overlap:
            raise ValueError(f"{self.table}: columns repeat primary key columns {sorted(overlap)}")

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
