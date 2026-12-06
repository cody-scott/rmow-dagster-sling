"""A Dagster Component, so connections, tables and the schedule can all live in one defs.yaml.

    # defs/dispatch_change_tracking/defs.yaml
    type: sling_change_tracking.ChangeTrackingComponent

    attributes:
      connections:
        MSSQL_DISPATCH:
          type: sqlserver
          host: sql01
          database: Dispatch
          user: svc_sling
          password: "{{ env.MSSQL_PASSWORD }}"
        SNOWFLAKE_RAW:
          type: snowflake
          account: myorg-myaccount
          ...
      schedule:
        cron: "0 * * * *"
      defaults:
        source_conn: MSSQL_DISPATCH
        target_conn: SNOWFLAKE_RAW
        target_schema: raw_dispatch
        asset_key_prefix: [snowflake, dispatch]
      tables:
        - table: dbo.JOBS
          primary_key: [id, job_date]
          columns: [customer_id, status, amount]

The table settings are the same as in tables.yaml (see load_tables). `tables_path` can point
at an existing tables.yaml instead of, or as well as, listing tables here.
"""

from pathlib import Path
from typing import Any

import dagster as dg
import yaml

from .assets import build_definitions
from .config import ChangeTrackedTable, tables_from_config
from .source import SqlServerChangeTracking


class TableDefaults(dg.Model, dg.Resolvable):
    """Settings applied to every table. Any table may override them."""

    source_conn: str | None = None
    target_conn: str | None = None
    target_schema: str | None = None
    asset_key_prefix: list[str] | None = None
    group_name: str | None = None
    sling_env: dict[str, str] | None = None
    target_options: dict[str, Any] | None = None


class TableConfig(TableDefaults):
    """One Change Tracking table."""

    table: str
    primary_key: list[str]
    columns: list[str]
    target_object: str | None = None
    asset_key: list[str] | None = None
    description: str | None = None


class ScheduleConfig(dg.Model, dg.Resolvable):
    """A schedule that materializes every table in this component."""

    cron: str
    name: str = "change_tracking_schedule"
    execution_timezone: str | None = None


class ChangeTrackingComponent(dg.Component, dg.Model, dg.Resolvable):
    """Replicate SQL Server Change Tracking tables with Sling, one asset per table.

    Attributes:
        connections: Sling connections, name -> properties (`type` plus whatever Sling
            needs for that type: host, user, password, ...). Use `{{ env.NAME }}` for
            secrets. A connection named in a table but not listed here is looked up the
            usual Sling way: an environment variable of that name, or the Sling env file.
        defaults: settings applied to every table; see TableDefaults.
        tables: the tables to replicate; see TableConfig.
        tables_path: a tables.yaml file, relative to this defs.yaml. Its tables are added
            to `tables`, and its `defaults` apply underneath `defaults` here.
        schedule: optional schedule that runs every table.
    """

    connections: dict[str, dict[str, Any]] = {}
    defaults: TableDefaults = TableDefaults()
    tables: list[TableConfig] = []
    tables_path: str | None = None
    schedule: ScheduleConfig | None = None

    def build_source(self) -> SqlServerChangeTracking:
        """The Change Tracking reader. Override to support another dialect or fake the source."""
        return SqlServerChangeTracking()

    def build_specs(self, base_dir: Path) -> list[ChangeTrackedTable]:
        """The table specs. `base_dir` is the defs.yaml's folder, for resolving `tables_path`."""
        defaults: dict[str, Any] = {}
        entries: list[dict[str, Any]] = []
        where = str(base_dir)

        if self.tables_path:
            path = Path(self.tables_path)
            if not path.is_absolute():
                path = base_dir / path
            data = yaml.safe_load(path.read_text()) or {}
            defaults.update(data.get("defaults") or {})
            entries.extend(data.get("tables") or [])
            where = f"{base_dir} (with {path.name})"

        defaults.update(self.defaults.model_dump(exclude_none=True))
        entries.extend(table.model_dump(exclude_none=True) for table in self.tables)
        return tables_from_config(defaults, entries, where=where)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        schedule = self.schedule
        return build_definitions(
            self.build_specs(context.path),
            cron_schedule=schedule.cron if schedule else None,
            schedule_name=schedule.name if schedule else "change_tracking_schedule",
            execution_timezone=schedule.execution_timezone if schedule else None,
            source=self.build_source(),
            connections=self.connections,
        )


def load_component_tables(defs_yaml: str | Path) -> list[ChangeTrackedTable]:
    """Table specs from a ChangeTrackingComponent defs.yaml, without loading a Dagster project.

    Used by the command line. `{{ ... }}` templates are not resolved, which only matters if
    a table setting uses one; connections are not read.
    """
    path = Path(defs_yaml)
    attributes = (yaml.safe_load(path.read_text()) or {}).get("attributes") or {}
    return ChangeTrackingComponent.model_validate(attributes).build_specs(path.parent)
