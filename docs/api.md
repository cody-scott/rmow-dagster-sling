# API reference

Everything listed here can be imported from `rmow_dagster_sling`.

```python
from rmow_dagster_sling import SlingReplicationCollectionComponent, SqlServerChangeTracking  # ...
```

Most projects use only the component, from YAML. The rest is for subclassing it, or for Change Tracking streams. Anything not listed here is internal and may change.

- [Component](#component): `SlingReplicationCollectionComponent`
- [Change Tracking](#change-tracking)
  - [Component methods](#component-methods)
  - [The source](#the-source): `SqlServerChangeTracking`, and the `ChangeTrackedTable` and `ChangeTrackingVersions` types its methods take and return
  - [Constants](#constants)
  - [Command line](#command-line)

## Component

### `SlingReplicationCollectionComponent`

A drop-in replacement for `dagster_sling.SlingReplicationCollectionComponent`, registered as `rmow_dagster_sling.SlingReplicationCollectionComponent`. It has the same class name as upstream's, so switching changes only the module prefix of `type:`, and it subclasses upstream's, so `isinstance(component, dagster_sling.SlingReplicationCollectionComponent)` holds.

It takes the same attributes (`connections`, `resource`, and `replications` with `path`, `op`, `translation`, `include_metadata`). Every stream gets its own op and asset. Plain streams run through dagster-sling's `execute`, as upstream runs them. Streams with `meta.change_tracking: true` are loaded from Change Tracking (see [below](#change-tracking)). See [Configuration](configuration.md).

```bash
dg scaffold defs rmow_dagster_sling.SlingReplicationCollectionComponent dispatch
```

In Python, the name clashes with upstream's, so import one of them module-qualified or under an alias:

```python
import dagster_sling  # upstream, module-qualified
from rmow_dagster_sling import SlingReplicationCollectionComponent


class MyComponent(SlingReplicationCollectionComponent):
    ...


assert issubclass(MyComponent, dagster_sling.SlingReplicationCollectionComponent)
```

Every asset has:

| Property | Value |
| --- | --- |
| key, group, description, tags, deps, kinds | As dagster-sling gives them for the same stream |
| op name | `{op.name or file stem}__{stream}` (see [Configuration](configuration.md#one-op-per-stream)) |
| op tags, backfill policy, pool | From the replication's `op`, as in dagster-sling |
| materialization metadata | dagster-sling's (`dagster/row_count` and column schema with `include_metadata`) |

## Change Tracking

What the package adds for streams with `meta.change_tracking: true`. See [Change Tracking](change-tracking/index.md).

### Component methods

Methods you can override in a subclass of the component:

| Method | Purpose |
| --- | --- |
| `build_source() -> SqlServerChangeTracking` | The Change Tracking reader. Return a subclass to change the SQL, or a fake in tests. |
| `execute_change_tracking(context, sling, replication, spec, source, replication_spec_model, translator)` | Runs one Change Tracking stream: plans the load, runs `sling.replicate`, and yields the `MaterializeResult`. The counterpart of dagster-sling's `execute`, which still runs plain streams. |

```python
from rmow_dagster_sling import SlingReplicationCollectionComponent, SqlServerChangeTracking


class MySource(SqlServerChangeTracking):
    ...


class MyComponent(SlingReplicationCollectionComponent):
    def build_source(self):
        return MySource()
```

Each Change Tracking stream's asset has, on top of what [every asset](#slingreplicationcollectioncomponent) has:

| Property | Value |
| --- | --- |
| kinds | `sling` (or what `translation` sets), plus `sqlserver` |
| definition metadata | `change_tracking/source_table`, `change_tracking/primary_key` |
| materialization metadata | `change_tracking_version`, `change_tracking_previous_version`, `change_tracking_mode`, plus dagster-sling's |

### The source

#### `SqlServerChangeTracking`

Produces the version numbers and SQL for each run. Subclass it to change the SQL or to fake the source in tests.

| Method | Returns |
| --- | --- |
| `get_versions(spec)` | `ChangeTrackingVersions`. Raises `dg.Failure` if Change Tracking isn't readable for the table. |
| `get_columns(spec)` | The table's column names, in table order, from `INFORMATION_SCHEMA.COLUMNS`. Called only when `select` doesn't list the columns. |
| `snapshot_sql(spec, current_version)` | SQL selecting every row, with `change_op = 'I'` and `change_version = current_version`. |
| `changes_sql(spec, last_version, current_version)` | SQL selecting rows changed after `last_version` and up to `current_version`. Deleted rows have null data columns. |

#### `ChangeTrackedTable`

A frozen dataclass: what the component builds for each Change Tracking stream, and what `SqlServerChangeTracking`'s methods receive. You don't create one yourself unless you're testing a source subclass. Lists are stored as tuples.

| Field | Type | From the stream |
| --- | --- | --- |
| `table` | `str` | The stream name, `schema.table` |
| `primary_key` | `tuple[str, ...]` | `primary_key` |
| `columns` | `tuple[str, ...] \| None` | `select`, without the key columns. `None` when `select` doesn't list the columns, so they're read from the table on each run. |
| `source_conn` | `str` | The replication's `source` |
| `exclude` | `tuple[str, ...]` | The names in `select: [-x, -y]`, without the `-`. Defaults to `()`; only set when `columns` is `None`. |

These properties are derived from the fields: `schema_name` (`"dbo"`), `table_name` (`"JOBS"`), and `is_resolved` (`True` when `columns` is set).

`spec.resolve(available)` returns the spec with `columns` filled in from a list of the table's column names, as described in [Which columns are read](change-tracking/how-it-works.md#which-columns-are-read). It raises `ValueError`, listing the available columns, if a key or excluded column isn't in the list. The SQL methods below need a resolved spec.

Identifiers are checked when the spec is built: see [Validation](change-tracking/index.md#validation).

```python
from rmow_dagster_sling import ChangeTrackedTable, SqlServerChangeTracking

spec = ChangeTrackedTable(
    table="dbo.JOBS", primary_key=["id", "job_date"], columns=["status", "amount"],
    source_conn="MSSQL_DISPATCH",
)
print(SqlServerChangeTracking().changes_sql(spec, last_version=100, current_version=120))
```

#### `ChangeTrackingVersions(current, min_valid)`

A `NamedTuple`. `current` is the database's latest version. `min_valid` is the oldest version still kept for the table.

### Constants

| Name | Value | Use |
| --- | --- | --- |
| `FULL_RELOAD_TAG` | `"change_tracking/full_reload"` | Run tag that forces a snapshot |
| `VERSION_KEY` | `"change_tracking_version"` | Materialization metadata key holding the synced version |
| `CHANGE_OP_COLUMN` | `"change_op"` | Target column with `I` / `U` / `D` |
| `CHANGE_VERSION_COLUMN` | `"change_version"` | Target column with the CT version |

### Command line

#### `python -m rmow_dagster_sling dba-setup CONFIG --user LOGIN [--retention-days N]`

Prints the `ALTER DATABASE`, `ALTER TABLE … ENABLE CHANGE_TRACKING` and `GRANT` statements for every Change Tracking stream. It connects to nothing; it only prints. `CONFIG` is a `SlingReplicationCollectionComponent` `defs.yaml`; only its Change Tracking streams are used. See [Command line](change-tracking/index.md#command-line). `--retention-days` defaults to 14.

The SQL each run sends to SQL Server is logged at debug level, so to see it, run the asset and look at the run's debug logs.

```bash
python -m rmow_dagster_sling dba-setup defs/dispatch/defs.yaml --user svc_sling --retention-days 7
```
