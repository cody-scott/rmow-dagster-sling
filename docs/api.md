# API reference

Everything listed here can be imported from `sling_change_tracking`.

```python
from sling_change_tracking import ChangeTrackingComponent, SqlServerChangeTracking  # ...
```

Most projects use only the component, from YAML. The rest is for subclassing it or its source.

- [Component](#component): `ChangeTrackingComponent`
- [Table specs](#table-specs): `ChangeTrackedTable`
- [The source](#the-source): `SqlServerChangeTracking`, `ChangeTrackingVersions`
- [Planning](#planning): `plan_load`, `LoadPlan`, `get_last_synced_version`
- [Constants](#constants)
- [Command line](#command-line)

## Component

### `ChangeTrackingComponent`

A drop-in replacement for `dagster_sling.SlingReplicationCollectionComponent`, registered as `sling_change_tracking.ChangeTrackingComponent`. It takes the same attributes (`connections`, `resource`, and `replications` with `path`, `op`, `translation`, `include_metadata`). Streams with `meta.change_tracking: true` are loaded from Change Tracking; other streams run through Sling as usual. Every stream gets its own op. See [Configuration](configuration.md).

Methods you can override in a subclass:

| Method | Purpose |
| --- | --- |
| `build_source() -> SqlServerChangeTracking` | The Change Tracking reader. Return a subclass to change the SQL, or a fake in tests. |
| `execute_change_tracking(context, sling, replication, spec, source, replication_spec_model, translator)` | Runs one Change Tracking stream: plans the load, runs `sling.replicate`, and yields the `MaterializeResult`. The counterpart of dagster-sling's `execute`, which still runs plain streams. |

```python
from sling_change_tracking import ChangeTrackingComponent, SqlServerChangeTracking


class MySource(SqlServerChangeTracking):
    ...


class MyComponent(ChangeTrackingComponent):
    def build_source(self):
        return MySource()
```

Each Change Tracking stream's asset has:

| Property | Value |
| --- | --- |
| key, group, description, tags, deps | As dagster-sling gives them for the same stream |
| kinds | `sling` (or what `translation` sets), plus `sqlserver` |
| op name | `{op.name or file stem}__{stream}` (see [Configuration](configuration.md#one-op-per-stream)) |
| pool | `op.pool` if set, otherwise `change_tracking_{schema}_{table}` |
| definition metadata | `change_tracking/source_table`, `change_tracking/target_object`, `change_tracking/primary_key` |
| materialization metadata | `change_tracking_version`, `change_tracking_previous_version`, `change_tracking_mode`, `rows_loaded`, plus dagster-sling's (`dagster/row_count` and column schema with `include_metadata`) |

`rows_loaded` is the number of rows Sling wrote in that run: the whole table for a snapshot, the changed rows for an incremental run. `-1` means it couldn't be read from Sling's log.

## Table specs

### `ChangeTrackedTable`

A frozen dataclass: what the component builds for each Change Tracking stream, and what `SqlServerChangeTracking`'s methods receive. You don't create one yourself unless you're testing a source subclass. Lists are stored as tuples.

| Field | Type | From the stream |
| --- | --- | --- |
| `table` | `str` | The stream name, `schema.table` |
| `primary_key` | `tuple[str, ...]` | `primary_key` |
| `columns` | `tuple[str, ...] \| None` | `select`, without the key columns. `None` when `select` doesn't list the columns, so they're read from the table on each run. |
| `source_conn`, `target_conn` | `str` | The replication's `source` and `target` |
| `target_object` | `str` | `object`, with `{stream_schema}`, `{stream_table}` and `{stream_name}` filled in |
| `asset_key` | `dg.AssetKey` | The asset's key |
| `exclude` | `tuple[str, ...]` | The names in `select: [-x, -y]`, without the `-`. Defaults to `()`; only set when `columns` is `None`. |

These properties are derived from the fields: `schema_name` (`"dbo"`), `table_name` (`"JOBS"`), `pool` (`"change_tracking_dbo_jobs"`), and `is_resolved` (`True` when `columns` is set).

`spec.resolve(available)` returns the spec with `columns` filled in from a list of the table's column names, as described in [Which columns are read](how-it-works.md#which-columns-are-read). It raises `ValueError`, listing the available columns, if a key or excluded column isn't in the list. The SQL methods below need a resolved spec.

Identifiers are checked when the spec is built: see [Validation](configuration.md#validation).

```python
import dagster as dg
from sling_change_tracking import ChangeTrackedTable, SqlServerChangeTracking

spec = ChangeTrackedTable(
    table="dbo.JOBS", primary_key=["id", "job_date"], columns=["status", "amount"],
    source_conn="MSSQL_DISPATCH", target_conn="SNOWFLAKE_RAW",
    target_object="raw_dispatch.dbo__jobs", asset_key=dg.AssetKey(["target", "dbo", "jobs"]),
)
print(SqlServerChangeTracking().changes_sql(spec, last_version=100, current_version=120))
```

## The source

### `SqlServerChangeTracking`

Produces the version numbers and SQL for each run. Subclass it to change the SQL or to fake the source in tests.

| Method | Returns |
| --- | --- |
| `get_versions(spec)` | `ChangeTrackingVersions`. Raises `dg.Failure` if Change Tracking isn't readable for the table. |
| `get_columns(spec)` | The table's column names, in table order, from `INFORMATION_SCHEMA.COLUMNS`. Called only when `select` doesn't list the columns. |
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

The `change_tracking_version` from the asset's latest materialization, or `None` if there isn't one. The component calls it on each run; you can also use it in your own assets.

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

Neither command connects to anything; they only print SQL. `CONFIG` is a `ChangeTrackingComponent` `defs.yaml`, and the Change Tracking streams of its replications are used. A file without `attributes:` (such as an old `tables.yaml`) is rejected with a pointer to [Configuration](configuration.md#command-line).

### `python -m sling_change_tracking preview CONFIG [--table T] [--last-version N] [--current-version N]`

Prints the snapshot and changes SQL for each table, or for just `--table`. For a stream whose columns are read at run time, it prints a comment saying so and uses the placeholder column `[__columns_read_at_run_time__]` in the SQL.

```bash
python -m sling_change_tracking preview defs/dispatch/defs.yaml --table dbo.JOBS --last-version 100 --current-version 120
```

### `python -m sling_change_tracking dba-setup CONFIG --user LOGIN [--retention-days N]`

Prints the `ALTER DATABASE`, `ALTER TABLE … ENABLE CHANGE_TRACKING` and `GRANT` statements for every table. `--retention-days` defaults to 14.

```bash
python -m sling_change_tracking dba-setup defs/dispatch/defs.yaml --user svc_sling --retention-days 7
```
