# Recipes

- [Several source databases](#several-source-databases)
- [Different schedules for different tables](#different-schedules-for-different-tables)
- [A full-reload job](#a-full-reload-job)
- [Adding your own assets, checks and sensors](#adding-your-own-assets-checks-and-sensors)
- [Snake_case column names](#snake_case-column-names)
- [Adding a constant column, such as the source system](#adding-a-constant-column-such-as-the-source-system)
- [Other targets: Postgres, BigQuery, …](#other-targets)
- [Testing your definitions without SQL Server](#testing-your-definitions-without-sql-server)

## Several source databases

Use one YAML file per database, each with its own connection and asset-key prefix, then merge the definitions:

```yaml
# dispatch.yaml
defaults:
  source_conn: MSSQL_DISPATCH
  target_conn: SNOWFLAKE_RAW
  target_schema: raw_dispatch
  asset_key_prefix: [snowflake, dispatch]
  group_name: dispatch
tables:
  - {table: dbo.JOBS, primary_key: [id, job_date], columns: [customer_id, status]}
```

```yaml
# billing.yaml
defaults:
  source_conn: MSSQL_BILLING
  target_conn: SNOWFLAKE_RAW
  target_schema: raw_billing
  asset_key_prefix: [snowflake, billing]
  group_name: billing
tables:
  - {table: dbo.INVOICES, primary_key: [invoice_id], columns: [customer_id, total]}
```

```python
# definitions.py
from pathlib import Path

import dagster as dg
from sling_change_tracking import build_definitions, load_tables

here = Path(__file__).parent

defs = dg.Definitions.merge(
    build_definitions(load_tables(here / "dispatch.yaml"), cron_schedule="0 * * * *", schedule_name="dispatch_hourly"),
    build_definitions(load_tables(here / "billing.yaml"), cron_schedule="30 * * * *", schedule_name="billing_hourly"),
)
```

Give each `build_definitions` call its own `schedule_name`. Two schedules with the same name would clash.

With the [Dagster Component](configuration.md#dagster-component-defsyaml), use one folder per database instead (`defs/dispatch_change_tracking/defs.yaml`, `defs/billing_change_tracking/defs.yaml`), each with its own connections, `schedule.name` and asset-key prefix.

If both databases have a table with the same name (`dbo.JOBS`), their default asset keys and target tables still differ, because the prefix and target schema differ.

## Different schedules for different tables

Build the assets once, then point a schedule at each subset:

```python
import dagster as dg
from sling_change_tracking import change_tracking_assets, load_tables

specs = load_tables("tables.yaml")
by_table = {spec.table: asset for spec, asset in zip(specs, change_tracking_assets(specs))}

big = [by_table["dbo.JOB_EVENTS"], by_table["dbo.AUDIT_LOG"]]
small = [asset for table, asset in by_table.items() if asset not in big]

defs = dg.Definitions(
    assets=list(by_table.values()),
    schedules=[
        dg.ScheduleDefinition(name="small_tables_every_15m", target=small, cron_schedule="*/15 * * * *"),
        dg.ScheduleDefinition(name="big_tables_nightly", target=big, cron_schedule="0 2 * * *"),
    ],
)
```

Or group by `group_name` and target the groups:

```python
dg.ScheduleDefinition(
    name="billing_hourly",
    target=dg.AssetSelection.groups("billing"),
    cron_schedule="0 * * * *",
)
```

## A full-reload job

A job with the full-reload tag already set lets anyone reload from the UI with one click, without typing tags:

```python
import dagster as dg
from sling_change_tracking import FULL_RELOAD_TAG, change_tracking_assets, load_tables

assets = change_tracking_assets(load_tables("tables.yaml"))

full_reload = dg.define_asset_job(
    name="change_tracking_full_reload",
    selection=assets,
    tags={FULL_RELOAD_TAG: "true"},
    description="Rebuild the selected tables from a fresh snapshot.",
)

defs = dg.Definitions(
    assets=assets,
    jobs=[full_reload],
    schedules=[dg.ScheduleDefinition(name="hourly", target=assets, cron_schedule="0 * * * *")],
)
```

In the UI, open **Jobs → change_tracking_full_reload**. Materialize everything, or pick the tables you want in the asset graph. From the terminal:

```bash
dagster job execute -f definitions.py -j change_tracking_full_reload
```

## Adding your own assets, checks and sensors

`build_definitions` is a shortcut. For anything more, build the assets with `change_tracking_assets` and assemble `Definitions` yourself:

```python
import dagster as dg
from sling_change_tracking import change_tracking_assets, load_tables

replication = change_tracking_assets(load_tables("tables.yaml"))


@dg.asset(deps=[dg.AssetKey(["snowflake", "dispatch", "dbo", "jobs"])])
def daily_job_summary() -> None:
    ...


@dg.run_failure_sensor
def alert_on_failure(context: dg.RunFailureSensorContext) -> None:
    ...  # post to Slack, page someone, etc.


defs = dg.Definitions(
    assets=[*replication, daily_job_summary],
    sensors=[alert_on_failure],
    schedules=[dg.ScheduleDefinition(name="hourly", target=replication, cron_schedule="0 * * * *")],
)
```

For one table, use `change_tracking_asset(spec)`.

## Snake_case column names

SQL Server columns are often PascalCase (`CustomerId`). To land them as `customer_id`:

```yaml
defaults:
  source_conn: MSSQL_DISPATCH
  target_conn: SNOWFLAKE_RAW
  target_schema: raw_dispatch
  target_options:
    column_casing: snake       # applies to every table

tables:
  - table: dbo.Customers
    primary_key: [CustomerId]  # source names here
    columns: [FirstName, LastName, CreatedOn]
```

The target gets `customer_id`, `first_name`, `last_name` and `created_on`, plus the usual extra columns.

## Adding a constant column, such as the source system

`SqlServerChangeTracking` builds the SQL that Sling runs. Subclass it to change that SQL, then pass your subclass as `source=`. This example tags every row with the system it came from. That's useful when several databases land in one schema:

```python
from sling_change_tracking import SqlServerChangeTracking, build_definitions, load_tables


class TagSourceSystem(SqlServerChangeTracking):
    def __init__(self, system: str):
        self.system = system

    def _tag(self, sql: str) -> str:
        return f"select s.*, cast('{self.system}' as varchar(20)) as source_system from ({sql}) as s"

    def snapshot_sql(self, spec, current_version):
        return self._tag(super().snapshot_sql(spec, current_version))

    def changes_sql(self, spec, last_version, current_version):
        return self._tag(super().changes_sql(spec, last_version, current_version))


defs = build_definitions(load_tables("plant_a.yaml"), source=TagSourceSystem("plant_a"))
```

The target gets a `source_system` column after `change_version`.

Keep each database in its own target table, which is the default when each has its own `target_schema`. Don't point two databases at one target table: the merge uses only the source table's primary key, so rows with the same key in both databases would overwrite each other. Combine them downstream instead, for example with a dbt `union all` that uses `source_system` to tell them apart.

## Other targets

Nothing in this package is specific to Snowflake. Any Sling database target works: set `target_conn` to that connection. The smoke tests replicate into Postgres:

```bash
export PG_RAW='postgres://loader:secret@pg01:5432/analytics?sslmode=require'
```

```yaml
defaults:
  source_conn: MSSQL_DISPATCH
  target_conn: PG_RAW
  target_schema: raw_dispatch
  asset_key_prefix: [postgres, dispatch]
```

Sling creates the target schema and tables if they don't exist. Column types are mapped by Sling, so check them once after the first run of a new target.

## Testing your definitions without SQL Server

To test your Dagster code without a SQL Server, subclass `SqlServerChangeTracking` and override the three methods so they target a database you have locally. The package's own end-to-end tests do this with SQLite:

```python
from sling import Connection
from sling_change_tracking import ChangeTrackingVersions, SqlServerChangeTracking, build_definitions


class FakeSqliteChangeTracking(SqlServerChangeTracking):
    """Each SQLite table has a `ver` column that plays the role of the CT version."""

    def get_versions(self, spec):
        name = spec.table_name.lower()
        row = Connection(spec.source_conn).exec(f"select max(ver) as cur from {name}")[0]
        return ChangeTrackingVersions(current=int(row["cur"]), min_valid=0)

    def snapshot_sql(self, spec, current_version):
        cols = ", ".join([*spec.primary_key, *spec.columns])
        return f"select {cols}, 'I' as change_op, {current_version} as change_version from {spec.table_name.lower()}"

    def changes_sql(self, spec, last_version, current_version):
        cols = ", ".join([*spec.primary_key, *spec.columns])
        return (
            f"select {cols}, 'U' as change_op, ver as change_version from {spec.table_name.lower()} "
            f"where ver > {last_version} and ver <= {current_version}"
        )


defs = build_definitions(specs, source=FakeSqliteChangeTracking())
```

`tests/test_end_to_end.py` shows a complete version with fixtures.
