# Recipes

- [Several source databases](#several-source-databases)
- [Different schedules for different streams](#different-schedules-for-different-streams)
- [A full-reload job](#a-full-reload-job)
- [Adding your own assets, checks and sensors](#adding-your-own-assets-checks-and-sensors)
- [Snake_case column names](#snake_case-column-names)
- [Adding a constant column, such as the source system](#adding-a-constant-column-such-as-the-source-system)
- [Other targets: Postgres, BigQuery, …](#other-targets)
- [Testing your definitions without SQL Server](#testing-your-definitions-without-sql-server)

The Python snippets go in defs files **beside** a component's folder, for example `defs/dispatch_jobs.py` next to `defs/dispatch/`. Dagster loads a folder that has a `defs.yaml` as that component only, so Python files inside it are ignored.

## Several source databases

Use one component folder per database, each with its own connections and replication file:

```text
defs/
├── dispatch/
│   ├── defs.yaml              # connections: MSSQL_DISPATCH, SNOWFLAKE_RAW
│   └── replication.yaml       # source: MSSQL_DISPATCH
├── billing/
│   ├── defs.yaml              # connections: MSSQL_BILLING, SNOWFLAKE_RAW
│   └── replication.yaml       # source: MSSQL_BILLING
└── schedules.py
```

```yaml
# defs/billing/replication.yaml
source: MSSQL_BILLING
target: SNOWFLAKE_RAW
defaults:
  object: raw_billing.{stream_schema}__{stream_table}
  meta:
    change_tracking: true
    dagster: {group: billing}
streams:
  dbo.INVOICES:
    primary_key: [invoice_id]
    select: [customer_id, total]
```

If both databases have a table with the same name (`dbo.JOBS`), give each its own target schema in `object`, and its own asset keys. The default key comes from the stream name, so two `dbo.JOBS` streams would clash. Set `object` on each stream (the key then comes from the object), or set `meta.dagster.asset_key`:

```yaml
streams:
  dbo.JOBS:
    object: raw_billing.dbo__jobs        # key: target/raw_billing/dbo__jobs
    primary_key: [id]
    select: [status]
```

One component can also hold several replication files, one per database, if you'd rather keep a single folder:

```yaml
replications:
  - path: dispatch.yaml                  # ops: dispatch__dbo_jobs, ...
  - path: billing.yaml                   # ops: billing__dbo_invoices, ...
```

## Different schedules for different streams

Give streams a Dagster group in `meta.dagster.group`, then point a schedule at each group:

```yaml
streams:
  dbo.JOB_EVENTS:
    primary_key: [event_id]
    select: [job_id, kind, happened_at]
    meta:
      change_tracking: true
      dagster: {group: dispatch_nightly}
  dbo.JOBS:
    primary_key: [id, job_date]
    select: [customer_id, status]
    meta:
      change_tracking: true
      dagster: {group: dispatch}
```

```python
# defs/dispatch_schedules.py
import dagster as dg

small_tables_every_15m = dg.ScheduleDefinition(
    name="dispatch_every_15m",
    target=dg.AssetSelection.groups("dispatch"),
    cron_schedule="*/15 * * * *",
)
big_tables_nightly = dg.ScheduleDefinition(
    name="dispatch_nightly",
    target=dg.AssetSelection.groups("dispatch_nightly"),
    cron_schedule="0 2 * * *",
)
```

You can also select by asset key, for example `dg.AssetSelection.assets(dg.AssetKey(["target", "dbo", "job_events"]))`, or by kind, for example `dg.AssetSelection.tag("dagster/kind/sqlserver", "")` for every Change Tracking stream.

## A full-reload job

A job with the full-reload tag already set lets anyone reload from the UI with one click, without typing tags:

```python
# defs/dispatch_jobs.py
import dagster as dg
from sling_change_tracking import FULL_RELOAD_TAG

dispatch_full_reload = dg.define_asset_job(
    name="dispatch_full_reload",
    selection=dg.AssetSelection.groups("dispatch"),
    tags={FULL_RELOAD_TAG: "true"},
    description="Rebuild the selected Change Tracking tables from a fresh snapshot.",
)
```

In the UI, open **Jobs → dispatch_full_reload**. Materialize everything, or pick the streams you want in the asset graph. Plain streams in the selection ignore the tag and run as usual.

## Adding your own assets, checks and sensors

Put them in defs files beside the component. Refer to the replication assets by key:

```python
# defs/dispatch_downstream.py
import dagster as dg


@dg.asset(deps=[dg.AssetKey(["target", "dbo", "jobs"])])
def daily_job_summary() -> None:
    ...


@dg.run_failure_sensor
def alert_on_failure(context: dg.RunFailureSensorContext) -> None:
    ...  # post to Slack, page someone, etc.
```

`dg list defs` prints every asset key the component made.

## Snake_case column names

SQL Server columns are often PascalCase (`CustomerId`). To land them as `customer_id`, set Sling's `column_casing` in `defaults` so it applies to every stream:

```yaml
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
  target_options:
    column_casing: snake
streams:
  dbo.Customers:
    primary_key: [CustomerId]            # source names here
    select: [FirstName, LastName, CreatedOn]
    meta: {change_tracking: true}
```

The target gets `customer_id`, `first_name`, `last_name` and `created_on`, plus `change_op` and `change_version`.

## Adding a constant column, such as the source system

`SqlServerChangeTracking` builds the SQL that Sling runs. Subclass it to change that SQL, then return your subclass from the component's `build_source`. This example tags every row with the system it came from. That's useful when several databases land in one schema:

```python
# my_project/components.py
from sling_change_tracking import ChangeTrackingComponent, SqlServerChangeTracking


class TagSourceSystem(SqlServerChangeTracking):
    def __init__(self, system: str):
        self.system = system

    def _tag(self, sql: str) -> str:
        return f"select s.*, cast('{self.system}' as varchar(20)) as source_system from ({sql}) as s"

    def snapshot_sql(self, spec, current_version):
        return self._tag(super().snapshot_sql(spec, current_version))

    def changes_sql(self, spec, last_version, current_version):
        return self._tag(super().changes_sql(spec, last_version, current_version))


class PlantAComponent(ChangeTrackingComponent):
    def build_source(self):
        return TagSourceSystem("plant_a")
```

```yaml
# defs/plant_a/defs.yaml
type: my_project.components.PlantAComponent
attributes: {...}                        # as for ChangeTrackingComponent
```

The target gets a `source_system` column after `change_version`.

Keep each database in its own target table. Don't point two databases at one target table: the merge uses only the source table's primary key, so rows with the same key in both databases would overwrite each other. Combine them downstream instead, for example with a dbt `union all` that uses `source_system` to tell them apart.

## Other targets

Nothing in this package is specific to Snowflake. Any Sling database target works: set the replication's `target` to that connection. The smoke tests replicate into Postgres:

```yaml
# defs.yaml
connections:
  PG_RAW:
    type: postgres
    host: pg01
    database: analytics
    user: loader
    password: "{{ env.PG_PASSWORD }}"
    sslmode: require
```

```yaml
# replication.yaml
source: MSSQL_DISPATCH
target: PG_RAW
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
```

Sling creates the target schema and tables if they don't exist. Column types are mapped by Sling, so check them once after the first run of a new target.

## Testing your definitions without SQL Server

To test your Dagster code without a SQL Server, subclass `SqlServerChangeTracking` so it reads a database you have locally, and return it from a component subclass. The package's own tests do this with SQLite:

```python
# tests/test_my_defs.py
from sling import Connection
from sling_change_tracking import ChangeTrackingComponent, ChangeTrackingVersions, SqlServerChangeTracking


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


class FakeComponent(ChangeTrackingComponent):
    def build_source(self):
        return FakeSqliteChangeTracking()
```

Load it with `dagster.components.testing.create_defs_folder_sandbox`, writing a `defs.yaml` whose `type:` is `test_my_defs.FakeComponent` and SQLite connections. `tests/test_component.py` shows a complete version with fixtures.
