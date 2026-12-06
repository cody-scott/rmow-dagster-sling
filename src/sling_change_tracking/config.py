"""Table configuration: what to replicate and where it lands."""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import dagster as dg
import yaml

# Plain identifiers only. Config values are interpolated into SQL, so anything else is rejected.
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

DEFAULT_SLING_ENV = {"SLING_LOADED_AT_COLUMN": "true"}  # adds _sling_loaded_at to the target


def _check_identifier(value: str, what: str) -> str:
    if not _IDENTIFIER.match(value):
        raise ValueError(f"Invalid {what} {value!r}: use letters, digits and underscores only.")
    return value


@dataclass(frozen=True)
class ChangeTrackedTable:
    """One SQL Server table with Change Tracking enabled, and where it lands in the target.

    Required:
        table:          source table as "schema.table", e.g. "dbo.JOBS"
        primary_key:    the table's primary key columns, e.g. ["id", "job_date"]
        columns:        non-key columns to replicate, listed explicitly
        source_conn:    Sling connection name for SQL Server (an env var holding its URL)
        target_conn:    Sling connection name for the target, e.g. Snowflake
        target_object:  target table as "schema.table"
        asset_key:      Dagster asset key

    Optional:
        group_name:     Dagster asset group
        sling_env:      extra Sling environment settings for this table's runs
        target_options: Sling target_options for this stream
        description:    asset description
    """

    table: str
    primary_key: tuple[str, ...]
    columns: tuple[str, ...]
    source_conn: str
    target_conn: str
    target_object: str
    asset_key: dg.AssetKey
    group_name: str | None = None
    sling_env: Mapping[str, str] = field(default_factory=lambda: dict(DEFAULT_SLING_ENV))
    target_options: Mapping[str, Any] = field(default_factory=dict)
    description: str | None = None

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


def change_tracked_table(
    table: str,
    primary_key: Sequence[str],
    columns: Sequence[str],
    *,
    source_conn: str,
    target_conn: str,
    target_schema: str | None = None,
    target_object: str | None = None,
    asset_key_prefix: Sequence[str] = (),
    asset_key: Sequence[str] | dg.AssetKey | None = None,
    group_name: str | None = None,
    sling_env: Mapping[str, str] | None = None,
    target_options: Mapping[str, Any] | None = None,
    description: str | None = None,
) -> ChangeTrackedTable:
    """Build a ChangeTrackedTable, deriving the target object and asset key from naming defaults.

    Defaults, when not given explicitly:
        target_object = "{target_schema}.{schema}__{table}"        (lowercase)
        asset_key     = [*asset_key_prefix, "{schema}", "{table}"]  (lowercase)
    """
    schema, _, name = table.partition(".")

    if target_object is None:
        if target_schema is None:
            raise ValueError(f"{table}: give target_object or target_schema")
        target_object = f"{target_schema}.{schema}__{name}".lower()

    if asset_key is None:
        asset_key = dg.AssetKey([*asset_key_prefix, schema.lower(), name.lower()])
    elif not isinstance(asset_key, dg.AssetKey):
        asset_key = dg.AssetKey(list(asset_key))

    return ChangeTrackedTable(
        table=table,
        primary_key=tuple(primary_key),
        columns=tuple(columns),
        source_conn=source_conn,
        target_conn=target_conn,
        target_object=target_object,
        asset_key=asset_key,
        group_name=group_name,
        sling_env=dict(DEFAULT_SLING_ENV if sling_env is None else sling_env),
        target_options=dict(target_options or {}),
        description=description,
    )


def load_tables(path: str | Path) -> list[ChangeTrackedTable]:
    """Load table specs from a YAML file.

    Format:

        defaults:                       # applied to every table; any table may override
          source_conn: MSSQL_SOURCE
          target_conn: SNOWFLAKE_RAW
          target_schema: raw_mysource
          asset_key_prefix: [snowflake, mysource]
          group_name: mysource

        tables:
          - table: dbo.JOBS
            primary_key: [id, job_date]
            columns: [col_a, col_b]
          - table: dbo.CASES
            primary_key: [case_id]
            columns: [status, opened_at]
            asset_key: [snowflake, mysource, dbo, cases]   # optional override
    """
    data = yaml.safe_load(Path(path).read_text()) or {}
    return tables_from_config(data.get("defaults") or {}, data.get("tables") or [], where=str(path))


def tables_from_config(
    defaults: Mapping[str, Any],
    tables: Sequence[Mapping[str, Any]],
    *,
    where: str = "config",
) -> list[ChangeTrackedTable]:
    """Build table specs from a `defaults` mapping and a list of table entries.

    Each entry is merged over `defaults` (the entry wins) and passed to change_tracked_table.
    This is what load_tables does with a YAML file, and what ChangeTrackingComponent does
    with its `defaults` and `tables` attributes.
    """
    if not tables:
        raise ValueError(f"{where}: no tables listed")

    specs = []
    for entry in tables:
        settings = {**defaults, **entry}
        try:
            specs.append(
                change_tracked_table(
                    settings.pop("table"),
                    settings.pop("primary_key"),
                    settings.pop("columns"),
                    **settings,
                )
            )
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(f"{where}: bad entry {entry.get('table', entry)!r}: {error}") from error

    keys = [spec.asset_key for spec in specs]
    duplicates = {key.to_user_string() for key in keys if keys.count(key) > 1}
    if duplicates:
        raise ValueError(f"{where}: duplicate asset keys {sorted(duplicates)}")
    return specs
