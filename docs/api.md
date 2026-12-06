# API reference

Everything listed here can be imported from `sling_change_tracking`.

```python
from sling_change_tracking import build_definitions, load_tables, change_tracked_table  # ...
```

- [Building definitions](#building-definitions): `build_definitions`, `change_tracking_assets`, `change_tracking_asset`
- [Dagster Component](#dagster-component): `ChangeTrackingComponent`, `sling_connections`
- [Table specs](#table-specs): `load_tables`, `tables_from_config`, `change_tracked_table`, `ChangeTrackedTable`
- [The source](#the-source): `SqlServerChangeTracking`, `ChangeTrackingVersions`
- [Planning](#planning): `plan_load`, `LoadPlan`, `get_last_synced_version`
- [Constants](#constants)
- [Command line](#command-line)

## Building definitions

### `build_definitions(specs, *, cron_schedule=None, schedule_name="change_tracking_schedule", execution_timezone=None, source=None, connections=None) -> dg.Definitions`

Builds one asset per spec, plus an optional schedule that materializes all of them.

| Parameter | Type | Description |
| --- | --- | --- |
| `specs` | `Sequence[ChangeTrackedTable]` | The tables. |
| `cron_schedule` | `str \| None` | A cron string, e.g. `"0 * * * *"`. If not given, no schedule is created. |
| `schedule_name` | `str` | The schedule's name. Must be unique within your code location. |
| `execution_timezone` | `str \| None` | The schedule's timezone, e.g. `"America/Toronto"`. Defaults to UTC. |
| `source` | `SqlServerChangeTracking \| None` | Overrides how versions and SQL are produced. See [Recipes](recipes.md#adding-a-constant-column-such-as-the-source-system). |
| `connections` | `Mapping[str, Mapping[str, Any]] \| None` | Sling connections defined inline, name → properties. See [Inline connections](configuration.md#inline-connections). |

```python
defs = build_definitions(load_tables("tables.yaml"), cron_schedule="0 * * * *", schedule_name="dispatch_hourly")
```

### `change_tracking_assets(specs, source=None, connections=None) -> list[dg.AssetsDefinition]`

The assets, with no schedule or `Definitions`. Use it to assemble your own definitions:

```python
assets = change_tracking_assets(load_tables("tables.yaml"))
defs = dg.Definitions(assets=[*assets, my_other_asset], schedules=[...])
```

### `change_tracking_asset(spec, source=None, connections=None) -> dg.AssetsDefinition`

The asset for one table. Each asset has:

| Property | Value |
| --- | --- |
| key | `spec.asset_key` |
| group | `spec.group_name` |
| kinds | `sling`, `sqlserver` |
| pool | `spec.pool` (`change_tracking_{schema}_{table}`) |
| definition metadata | `change_tracking/source_table`, `change_tracking/target_object`, `change_tracking/primary_key` |
| materialization metadata | `change_tracking_version`, `change_tracking_previous_version`, `change_tracking_mode`, `rows_loaded` |

## Dagster Component

### `ChangeTrackingComponent`

A Dagster Component, used from a `defs.yaml` with `type: sling_change_tracking.ChangeTrackingComponent`. Its attributes are `connections`, `defaults`, `tables`, `tables_path` and `schedule`; see [Configuration](configuration.md#dagster-component-defsyaml). It builds the same assets and schedule as `build_definitions`.

| Method | Description |
| --- | --- |
| `build_source() -> SqlServerChangeTracking` | The Change Tracking reader. Override it in a subclass to use a custom source. |
| `build_specs(base_dir) -> list[ChangeTrackedTable]` | The table specs, with `tables_path` resolved relative to `base_dir`. |

To build it in Python, for example in a test, pass the attributes as keyword arguments:

```python
component = ChangeTrackingComponent(
    connections={"SRC": {"type": "sqlite", "instance": "/tmp/src.db"}},
    defaults={"source_conn": "SRC", "target_conn": "TGT", "target_schema": "main"},
    tables=[{"table": "dbo.JOBS", "primary_key": ["id"], "columns": ["col_a"]}],
)
defs = dg.component_defs(component=component)
```

### `sling_connections(connections)`

A context manager that puts inline connections in the environment, as JSON under their names, and restores the previous environment on exit. The assets use it around each sync. Use it yourself to run Sling or `sling.Connection(...)` against the same connections outside an asset:

```python
with sling_connections({"MSSQL": {"type": "sqlserver", "host": "sql01", "database": "Dispatch", ...}}):
    Connection("MSSQL").exec("select 1 as ok")
```

## Table specs

### `load_tables(path) -> list[ChangeTrackedTable]`

Reads a YAML file with `defaults` and `tables` (see [Configuration](configuration.md#yaml)). Raises `ValueError` naming the bad entry if a table is invalid, if no tables are listed, or if two tables share an asset key.

```python
specs = load_tables(Path(__file__).parent / "tables.yaml")
```

### `tables_from_config(defaults, tables, *, where="config") -> list[ChangeTrackedTable]`

What `load_tables` does once the YAML is parsed: merges each table entry over `defaults` (the entry wins), builds the specs, and rejects duplicate asset keys. `where` is used in error messages.

### `change_tracked_table(table, primary_key, columns, *, source_conn, target_conn, target_schema=None, target_object=None, asset_key_prefix=(), asset_key=None, group_name=None, sling_env=None, target_options=None, description=None) -> ChangeTrackedTable`

Builds a spec and derives the target table and asset key that you don't give:

```python
spec = change_tracked_table(
    "dbo.JOBS", ["id", "job_date"], ["status", "amount"],
    source_conn="MSSQL_DISPATCH", target_conn="SNOWFLAKE_RAW",
    target_schema="raw_dispatch", asset_key_prefix=["snowflake", "dispatch"],
)
spec.target_object              # 'raw_dispatch.dbo__jobs'
spec.asset_key.to_user_string() # 'snowflake/dispatch/dbo/jobs'
spec.pool                       # 'change_tracking_dbo_jobs'
```

Raises `ValueError` if neither `target_schema` nor `target_object` is given. [Configuration](configuration.md#settings-reference) describes every parameter.

### `ChangeTrackedTable`

A frozen dataclass: the full spec for one table, with nothing derived. Lists are stored as tuples.

| Field | Type |
| --- | --- |
| `table` | `str` |
| `primary_key` | `tuple[str, ...]` |
| `columns` | `tuple[str, ...]` |
| `source_conn`, `target_conn`, `target_object` | `str` |
| `asset_key` | `dg.AssetKey` |
| `group_name`, `description` | `str \| None` |
| `sling_env` | `Mapping[str, str]` (default `{"SLING_LOADED_AT_COLUMN": "true"}`) |
| `target_options` | `Mapping[str, Any]` |

These properties are derived from the fields: `schema_name` (`"dbo"`), `table_name` (`"JOBS"`), and `pool` (`"change_tracking_dbo_jobs"`).

Identifiers are checked when the spec is built: see [Validation](configuration.md#validation).

## The source

### `SqlServerChangeTracking`

Produces the version numbers and SQL for each run. Subclass it to change the SQL or to fake the source in tests.

| Method | Returns |
| --- | --- |
| `get_versions(spec)` | `ChangeTrackingVersions`. Raises `dg.Failure` if Change Tracking isn't readable for the table. |
| `snapshot_sql(spec, current_version)` | SQL selecting every row, with `change_op = 'I'` and `change_version = current_version`. |
| `changes_sql(spec, last_version, current_version)` | SQL selecting rows changed after `last_version` and up to `current_version`. Deleted rows have null data columns. |

```python
source = SqlServerChangeTracking()
print(source.changes_sql(spec, last_version=100, current_version=120))
```

### `ChangeTrackingVersions(current, min_valid)`

A `NamedTuple`. `current` is the database's latest version. `min_valid` is the oldest version still kept for the table.

## Planning

### `plan_load(spec, versions, last_version, full_reload, source) -> LoadPlan`

Decides what a run loads. This is the logic described in [How it works](how-it-works.md#a-run-step-by-step):

```python
plan_load(spec, ChangeTrackingVersions(current=120, min_valid=50), last_version=None, full_reload=False, source=source)
# LoadPlan(mode='full-refresh', sql='select ... from [dbo].[JOBS] as t')

plan_load(spec, ChangeTrackingVersions(current=120, min_valid=50), last_version=100, full_reload=False, source=source)
# LoadPlan(mode='incremental', sql='select ... from CHANGETABLE(CHANGES [dbo].[JOBS], 100) ...')

plan_load(spec, ChangeTrackingVersions(current=120, min_valid=101), last_version=100, full_reload=False, source=source)
# raises dg.Failure: last synced CT version 100 is older than the oldest retained version 101 ...
```

### `LoadPlan(mode, sql)`

A `NamedTuple`. `mode` is `FULL_REFRESH` or `INCREMENTAL`.

### `get_last_synced_version(context) -> int | None`

The `change_tracking_version` from the asset's latest materialization, or `None` if there isn't one. It's called inside the asset; you can also use it in your own assets.

## Constants

| Name | Value | Use |
| --- | --- | --- |
| `FULL_RELOAD_TAG` | `"change_tracking/full_reload"` | Run tag that forces a snapshot |
| `VERSION_KEY` | `"change_tracking_version"` | Materialization metadata key holding the synced version |
| `FULL_REFRESH` | `"full-refresh"` | Sling mode for snapshots |
| `INCREMENTAL` | `"incremental"` | Sling mode for change merges |
| `CHANGE_OP_COLUMN` | `"change_op"` | Target column with `I` / `U` / `D` |
| `CHANGE_VERSION_COLUMN` | `"change_version"` | Target column with the CT version |

## Command line

Neither command connects to anything; they only print SQL. `CONFIG` is a `tables.yaml`, or a `defs.yaml` for `ChangeTrackingComponent` (its `connections` are ignored).

### `python -m sling_change_tracking preview CONFIG [--table T] [--last-version N] [--current-version N]`

Prints the snapshot and changes SQL for each table, or for just `--table`.

```bash
python -m sling_change_tracking preview tables.yaml --table dbo.JOBS --last-version 100 --current-version 120
```

### `python -m sling_change_tracking dba-setup CONFIG --user LOGIN [--retention-days N]`

Prints the `ALTER DATABASE`, `ALTER TABLE … ENABLE CHANGE_TRACKING` and `GRANT` statements for every table. `--retention-days` defaults to 14.

```bash
python -m sling_change_tracking dba-setup tables.yaml --user svc_sling --retention-days 7
```
