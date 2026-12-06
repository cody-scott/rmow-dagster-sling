# Configuration

`ChangeTrackingComponent` is configured the same way as `dagster_sling.SlingReplicationCollectionComponent`: a `defs.yaml` for the component, and one or more normal Sling `replication.yaml` files. To switch between the two components, change only `type:`. A full example is in [`examples/component/`](../examples/component/).

- [defs.yaml](#defsyaml)
- [replication.yaml](#replicationyaml)
- [Stream settings](#stream-settings)
- [One op per stream](#one-op-per-stream)
- [Asset keys and names](#asset-keys-and-names)
- [Schedules](#schedules)
- [Connections](#connections)
- [Sling options](#sling-options)
- [Validation](#validation)
- [Command line](#command-line)

## defs.yaml

```yaml
# defs/dispatch/defs.yaml (identical to dagster-sling's except `type`)
type: sling_change_tracking.ChangeTrackingComponent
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

No other attributes exist, and there's no schedule. Every Change Tracking setting lives in the replication file, in a stream's `meta`.

## replication.yaml

A normal Sling replication file. Streams with `meta.change_tracking: true` are loaded from Change Tracking, and every other stream runs through Sling exactly as dagster-sling runs it.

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
  dbo.JOBS:                             # Change Tracking, every column
    primary_key: [id, job_date]
    meta: {change_tracking: true}

  dbo.CASES:
    primary_key: case_id                # a string works for a single column
    select: [-notes, -attachment]       # every column except these
    meta:
      change_tracking: true
      dagster:
        description: Customer support cases.

  dbo.PAYMENTS:
    primary_key: payment_id
    select: [job_id, amount, paid_at]   # exactly these, plus the key
    meta: {change_tracking: true}

  dbo.STATUS_CODES:                     # plain Sling stream: a small lookup table
    mode: full-refresh
```

To make every stream in a file Change Tracking, put the flag in `defaults` and turn it off where you need a plain stream:

```yaml
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
  meta: {change_tracking: true}
streams:
  dbo.JOBS:     {primary_key: [id, job_date]}
  dbo.CASES:    {primary_key: [case_id], select: [-notes]}
  dbo.STATUS_CODES:
    mode: full-refresh
    meta: {change_tracking: false}      # a stream's own value wins
```

## Stream settings

| Stream setting | Change Tracking stream | Plain stream |
| --- | --- | --- |
| `meta.change_tracking` | `true`, on the stream or in `defaults.meta` | Missing or `false` |
| `primary_key` | Required (list or string). Sling merges on it, so it must match the real key in SQL Server. | As in Sling |
| `select` | Optional, as in Sling. See [Choosing columns](#choosing-columns). | As in Sling |
| `object` | The target table | As in Sling |
| `target_options`, `source_options` | Passed to Sling | As in Sling |
| `mode`, `sql`, `update_key` | Ignored: each run sets its own mode and SQL | As in Sling |
| stream name | One table, `schema.table`. Wildcards such as `dbo.*` are rejected. | Wildcards work as in dagster-sling |

Everything else (`meta.dagster` asset keys, groups, descriptions and deps, `translation`, the replication's `env`) works as in dagster-sling.

### Choosing columns

`select` on a Change Tracking stream works as it does in Sling:

| `select` | Columns replicated | Columns read from SQL Server on each run |
| --- | --- | --- |
| missing, `*` or `["*"]` | every column | yes |
| `[-notes, -attachment]` | every column except these | yes |
| `[customer_id, status]` | exactly these, plus the primary key | no |

The primary key columns are always replicated, so you don't need to list them. Excluding one is an error.

When `select` doesn't list the columns, each run reads them from `INFORMATION_SCHEMA.COLUMNS`, in table order, just before it builds the SQL. Nothing is read when Dagster loads the definitions. Names are matched case-insensitively, and the source's casing is kept (`select: [-NOTES]` drops `Notes`). The primary key columns keep the casing you gave in `primary_key`.

You can't mix included and excluded columns (`[status, -notes]`). That fails when the definitions load. An excluded column that isn't in the table fails the run, and the error lists the table's columns.

### Schema drift

Which form you pick decides what happens when the source table changes:

- **`select` missing or exclusions only.** A new source column is picked up by the next run. Sling adds it to the target (its default `add_new_columns`), and rows loaded earlier hold null in it until they change or you [reload the table](operations.md#full-reload). A dropped source column stays in the target and is null in new rows. No run fails, and nobody has to step in.
- **An explicit list.** New source columns are left out until you add them to `select`. A listed column that's renamed or dropped fails the run with SQL Server's "Invalid column name" error. The version isn't advanced, so no changes are lost once you fix `select`.

Use an explicit list or exclusions to keep sensitive columns such as `ssn` out of the warehouse. With exclusions, a new sensitive column is replicated until you exclude it, so use an explicit list if that matters.

## One op per stream

dagster-sling runs a whole replication as one op. This component makes every stream its own op and asset, Change Tracking or not. Streams run in parallel, and one failing doesn't stop the others.

Op names are `{op.name or replication file stem}__{stream}`, lowercased, with anything other than letters, digits and `_` replaced by `_`. For example, `dbo.JOBS` in `replication.yaml` becomes `replication__dbo_jobs`.

Change Tracking ops also get a [concurrency pool](https://docs.dagster.io/guides/operate/managing-concurrency) per table, `change_tracking_{schema}_{table}` (for example `change_tracking_dbo_jobs`), unless `op.pool` sets one. See [Operations](operations.md#concurrency).

## Asset keys and names

Asset keys, groups and descriptions are exactly what dagster-sling gives for the same files. Swapping the component's `type:` doesn't change them, so materialization history and downstream lineage carry over. In short:

- With no overrides, the key comes from the stream's `object` if the stream sets one, otherwise from the stream name, prefixed with `target`. For example, `dbo.JOBS` gives `target/dbo/jobs`.
- `meta.dagster.asset_key` on a stream sets the key, dot-separated: `asset_key: snowflake.dispatch.dbo.jobs`.
- `translation` in `defs.yaml` can rewrite keys for the whole replication. See dagster-sling's docs.

The target table name is Sling's `object`. A common pattern is `defaults: {object: raw_dispatch.{stream_schema}__{stream_table}}`. The double underscore keeps `dbo.JOBS` and `sales.JOBS` apart in one target schema.

**Matching dbt:** if dbt reads these tables as sources, set each source's `meta.dagster.asset_key` to the same key. Dagster then draws the lineage from the replication asset to your dbt models. See [Using the data downstream](downstream.md#dbt-sources).

## Schedules

Like dagster-sling's component, `ChangeTrackingComponent` has no schedule. Add one in a defs file next to the component's folder, not inside it. Dagster loads a folder with a `defs.yaml` as that component only, and it ignores the other Python files in that folder.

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

Either way, **always set the SQL Server database**. Without it, Sling connects to the login's default database, usually `master`, and the run fails with "Change Tracking is not enabled". In a URL, the database goes in `?database=`. The path is the *instance* name, so `sqlserver://…:1433/Dispatch` doesn't do what it looks like.

The Change Tracking version lookup uses the same connections as Sling, so nothing extra is needed. For every connection option, see [Sling's connection docs](https://docs.slingdata.io/connections/database-connections).

## Sling options

Stream settings other than `mode`, `sql`, `select` and `update_key` are passed to Sling as you wrote them. For example, to snake_case the column names (`CustomerId` → `customer_id`):

```yaml
streams:
  dbo.STAFF:
    primary_key: [StaffId]
    target_options:
      column_casing: snake
    meta: {change_tracking: true}
```

The primary key and any column names in `select` stay as they are in SQL Server (`StaffId`). Only the target column names change. See [Sling's target options](https://docs.slingdata.io/concepts/replication/target-options) for the full list.

Sling environment settings go in the replication's `env`, and they apply to every stream in the file:

```yaml
env:
  SLING_LOADED_AT_COLUMN: true          # add a _sling_loaded_at timestamp column
  SLING_ALLOW_EMPTY: true               # create the target table even if the source is empty
```

## Validation

Change Tracking streams are checked when Dagster loads the definitions, so mistakes show up before any run. Each error names the stream.

| Mistake | Error |
| --- | --- |
| no `primary_key` | `stream 'dbo.JOBS': Change Tracking streams need primary_key` |
| `select: [status, -notes]` | `stream 'dbo.JOBS': select can't mix included and excluded (-) columns; …` |
| `select: [-id]` where `id` is the key | `stream 'dbo.JOBS': dbo.JOBS: select excludes primary key columns ['id']; key columns are always replicated` |
| `dbo.*` as a Change Tracking stream | `stream 'dbo.*': Change Tracking streams can't use wildcards; list each table as its own stream` |
| stream name `JOBS` | `stream 'JOBS': table must be 'schema.table', got 'JOBS'` |
| `select: [opened at]` | `stream 'dbo.JOBS': Invalid column 'opened at': use letters, digits and underscores only.` |

Names must be plain identifiers: letters, digits and underscores, not starting with a digit. They're written into SQL, so anything else is rejected. A table or column whose name has spaces or other characters isn't supported. When the columns are read from the table, a run fails on such a column and tells you to leave it out with `select: ['-<name>']`.

Errors that need the table's columns, such as excluding a column that doesn't exist, show up when the run starts. See [Operations](operations.md#troubleshooting). A view doesn't help, because `CHANGETABLE` only works on base tables.

## Command line

`preview` and `dba-setup` read the component's `defs.yaml` and use its Change Tracking streams:

```bash
python -m sling_change_tracking preview defs/dispatch/defs.yaml --table dbo.JOBS
python -m sling_change_tracking dba-setup defs/dispatch/defs.yaml --user svc_sling
```

A `tables.yaml` from earlier versions is rejected with a pointer to this page. To move one over, make each table a stream with `meta: {change_tracking: true}`, `primary_key`, and `select` set to its `columns` (or leave `select` out to replicate every column). Put `target_schema` into `defaults.object`, and `source_conn` / `target_conn` into `source` / `target`.

See the [API reference](api.md#command-line) for every option.
