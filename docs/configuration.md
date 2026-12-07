# Configuration

`rmow_dagster_sling.SlingReplicationCollectionComponent` is configured the same way as `dagster_sling.SlingReplicationCollectionComponent`: a `defs.yaml` for the component, and one or more normal Sling `replication.yaml` files. To switch between the two components, change only the module prefix of `type:`. A full example is in [`examples/component/`](../examples/component/).

- [defs.yaml](#defsyaml)
- [replication.yaml](#replicationyaml)
- [Change Tracking streams](#change-tracking-streams)
- [One op per stream](#one-op-per-stream)
- [Asset keys and names](#asset-keys-and-names)
- [Schedules](#schedules)
- [Connections](#connections)
- [Sling options](#sling-options)
- [Validation](#validation)

## defs.yaml

```yaml
# defs/dispatch/defs.yaml (identical to dagster-sling's except the module prefix of `type`)
type: rmow_dagster_sling.SlingReplicationCollectionComponent
attributes:
  connections:
    MSSQL_DISPATCH:
      type: sqlserver
      host: sql01
      database: Dispatch
      user: svc_sling
      password: "{{ env.MSSQL_PASSWORD }}"
    SNOWFLAKE_RAW: {type: snowflake, account: myorg-myaccount, user: loader, database: RAW, warehouse: LOADING, role: LOADER}
  replications:
    - path: replication.yaml
      include_metadata: [row_count]   # row_count and column_metadata, as in dagster-sling
      # op: {name: ..., tags: {...}, backfill_policy: ..., pool: ...}
      # translation: {...}
```

| Attribute | What it does |
| --- | --- |
| `connections` | Sling connections by name, as in dagster-sling. They can also come from environment variables (see [Connections](#connections)). |
| `resource` | A `SlingResource` instead of `connections`, as in dagster-sling. |
| `replications[].path` | A Sling replication file, relative to `defs.yaml`. |
| `replications[].op` | `name`, `tags`, `backfill_policy` and `pool`, applied to every stream's op. `name` replaces the file stem in op names. |
| `replications[].translation` | Asset spec overrides, as in dagster-sling. |
| `replications[].include_metadata` | `row_count` adds `dagster/row_count`, the target table's row count after the run. `column_metadata` adds the target's column schema. |

No other attributes exist, and there's no schedule. The only setting this component adds, `meta.change_tracking`, lives in the replication file.

## replication.yaml

A normal Sling replication file. Every stream runs through Sling exactly as dagster-sling runs it, each in its own op (see [One op per stream](#one-op-per-stream)). Every Sling stream setting works: `mode`, `primary_key`, `update_key`, `select`, `sql`, `object`, `source_options`, `target_options`, wildcards such as `dbo.*`, and the rest.

```yaml
# defs/dispatch/replication.yaml
source: MSSQL_DISPATCH
target: SNOWFLAKE_RAW

env:
  SLING_LOADED_AT_COLUMN: true          # optional: adds a _sling_loaded_at column to every target

defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
  meta:
    dagster: {group: dispatch}

streams:
  dbo.STATUS_CODES:                     # a small lookup table, copied in full each run
    mode: full-refresh

  dbo.CUSTOMERS:                        # new and changed rows, by a modified column
    mode: incremental
    primary_key: [customer_id]
    update_key: modified_at
    meta:
      dagster:
        description: Customers, from the dispatch system.

  dbo.JOBS:                             # a Change Tracking stream (see below)
    primary_key: [id, job_date]
    meta: {change_tracking: true}
```

## Change Tracking streams

A stream with `meta.change_tracking: true` (on the stream or in `defaults.meta`) is loaded from SQL Server Change Tracking instead: a snapshot on the first run, then only the rows changed since the last run. It needs `primary_key`, takes an optional `select`, and ignores `mode`, `sql` and `update_key`. Streams without the flag aren't affected.

Its settings, column choice, schema drift and validation are covered in [Change Tracking](change-tracking/index.md#stream-settings).

## One op per stream

dagster-sling runs a whole replication as one op. This component makes every stream its own op and asset, plain or Change Tracking. Streams run in parallel, one failing doesn't stop the others, and you can [re-run one on its own](operations.md#re-running-one-stream). With Dagster's default multiprocess executor, each op runs in its own process.

Op names are `{op.name or replication file stem}__{stream}`, lowercased, with anything other than letters, digits and `_` replaced by `_`. For example, `dbo.JOBS` in `replication.yaml` becomes `replication__dbo_jobs`.

## Asset keys and names

Asset keys, groups and descriptions are exactly what dagster-sling gives for the same files. Swapping the component's `type:` doesn't change them, so materialization history and downstream lineage carry over. In short:

- With no overrides, the key comes from the stream's `object` if the stream sets one, otherwise from the stream name, prefixed with `target`. For example, `dbo.JOBS` gives `target/dbo/jobs`.
- `meta.dagster.asset_key` on a stream sets the key, dot-separated: `asset_key: snowflake.dispatch.dbo.jobs`.
- `translation` in `defs.yaml` can rewrite keys for the whole replication. See dagster-sling's docs.

The target table name is Sling's `object`. A common pattern is `defaults: {object: raw_dispatch.{stream_schema}__{stream_table}}`. The double underscore keeps `dbo.JOBS` and `sales.JOBS` apart in one target schema.

**Matching dbt:** if dbt reads these tables as sources, set each source's `meta.dagster.asset_key` to the same key. Dagster then draws the lineage from the replication asset to your dbt models. See [Using the data downstream](change-tracking/downstream.md#dbt-sources).

## Schedules

Like dagster-sling's component, this component has no schedule. Add one in a defs file next to the component's folder, not inside it. Dagster loads a folder with a `defs.yaml` as that component only, and it ignores the other Python files in that folder.

```python
# defs/dispatch_schedules.py (beside defs/dispatch/)
import dagster as dg

dispatch_hourly = dg.ScheduleDefinition(
    name="dispatch_hourly",
    target=dg.AssetSelection.groups("dispatch"),
    cron_schedule="0 * * * *",
)
```

[Recipes](recipes.md#different-schedules-for-different-streams) shows different schedules for different streams.

## Connections

You can give connections in two ways.

**In `defs.yaml`**, under `connections:`, as in dagster-sling. Use `{{ env.NAME }}` for secrets:

```yaml
connections:
  MSSQL_DISPATCH:
    type: sqlserver
    host: sql01.corp.local
    port: 1433
    database: Dispatch                  # always set it (see below)
    user: svc_sling
    password: "{{ env.MSSQL_PASSWORD }}"
    # encrypt: disable                  # e.g. for a local container
  SNOWFLAKE_RAW:
    type: snowflake
    account: myorg-myaccount
    user: loader
    database: RAW
    warehouse: LOADING
    role: LOADER
    private_key_path: "{{ env.SNOWFLAKE_PRIVATE_KEY_PATH }}"
```

**As environment variables.** Leave a connection out of `connections:`, and Sling reads an environment variable with the same name, holding a URL:

```bash
# SQL Server: database in the query string, password URL-encoded
export MSSQL_DISPATCH='sqlserver://svc_sling:S3cret%21@sql01.corp.local:1433?database=Dispatch'

# SQL Server named instance
export MSSQL_DISPATCH='sqlserver://svc_sling:S3cret%21@sql01.corp.local/INST2?database=Dispatch'

# Snowflake with key-pair authentication
export SNOWFLAKE_RAW='snowflake://loader@myorg-myaccount/RAW?warehouse=LOADING&role=LOADER&private_key_path=/secrets/loader.p8'

# Postgres
export PG_RAW='postgres://loader:secret@pg01:5432/analytics?sslmode=require'
```

Either way, **always set the SQL Server database**. Without it, Sling connects to the login's default database, usually `master`, so plain streams read the wrong database and Change Tracking streams fail with "Change Tracking is not enabled". In a URL, the database goes in `?database=`. The path is the *instance* name, so `sqlserver://…:1433/Dispatch` doesn't do what it looks like.

Change Tracking streams look up versions through the same connections as Sling, so they need nothing extra. For every connection option, see [Sling's connection docs](https://docs.slingdata.io/connections/database-connections).

## Sling options

Stream settings are passed to Sling as you wrote them (on a Change Tracking stream, all but `mode`, `sql`, `select` and `update_key`). For example, to snake_case the column names (`CustomerId` → `customer_id`):

```yaml
streams:
  dbo.STAFF:
    mode: full-refresh
    target_options:
      column_casing: snake
```

On a Change Tracking stream, the primary key and any column names in `select` stay as they are in SQL Server (`StaffId`). Only the target column names change. See [Sling's target options](https://docs.slingdata.io/concepts/replication/target-options) for the full list.

Sling environment settings go in the replication's `env`, and they apply to every stream in the file:

```yaml
env:
  SLING_LOADED_AT_COLUMN: true          # add a _sling_loaded_at timestamp column
  SLING_ALLOW_EMPTY: true               # create the target table even if the source is empty
```

## Validation

`dg check defs` loads the component, so mistakes in `defs.yaml` show up before any run, as with dagster-sling. Change Tracking streams are checked too: a missing `primary_key`, a wildcard stream name or a bad `select` fails the load, and the error names the stream. See [Validation](change-tracking/index.md#validation) for the full list.
