# Configuration

There are two ways to describe tables: a YAML file, or Python. Both produce the same `ChangeTrackedTable` specs, and both pass them to `build_definitions`.

- [YAML](#yaml)
- [Python](#python)
- [Settings reference](#settings-reference)
- [Derived names](#derived-names)
- [Connections](#connections)
- [Sling options per table](#sling-options-per-table)
- [Validation](#validation)

## YAML

```yaml
# tables.yaml
defaults:                                 # applied to every table; any table can override any of them
  source_conn: MSSQL_DISPATCH
  target_conn: SNOWFLAKE_RAW
  target_schema: raw_dispatch
  asset_key_prefix: [snowflake, dispatch]
  group_name: dispatch

tables:
  - table: dbo.JOBS
    primary_key: [id, job_date]
    columns: [customer_id, status, amount]

  - table: dbo.CASES
    primary_key: [case_id]
    columns: [status, opened_at, closed_at]
    description: Customer support cases.

  - table: dbo.JOB_TAGS                   # a link table: key columns only
    primary_key: [job_id, tag_id]
    columns: []

  - table: sales.ORDERS                   # override the derived names
    primary_key: [order_id]
    columns: [customer_id, total]
    target_object: raw_dispatch.orders
    asset_key: [snowflake, dispatch, orders]
    group_name: sales
```

```python
from sling_change_tracking import build_definitions, load_tables

defs = build_definitions(load_tables("tables.yaml"), cron_schedule="0 * * * *")
```

Each table's settings are `defaults` merged with that table's entry, and the table's own values win. `load_tables` checks every entry when it loads. A bad entry is reported by name:

```text
ValueError: tables.yaml: bad entry 'dbo.CASES': Invalid column 'opened at': use letters, digits and underscores only.
```

## Python

Use `change_tracked_table` when you'd rather keep everything in code, or generate the list:

```python
from sling_change_tracking import build_definitions, change_tracked_table

common = dict(
    source_conn="MSSQL_DISPATCH",
    target_conn="SNOWFLAKE_RAW",
    target_schema="raw_dispatch",
    asset_key_prefix=["snowflake", "dispatch"],
    group_name="dispatch",
)

specs = [
    change_tracked_table("dbo.JOBS", ["id", "job_date"], ["customer_id", "status", "amount"], **common),
    change_tracked_table("dbo.CASES", ["case_id"], ["status", "opened_at", "closed_at"], **common),
    change_tracked_table("dbo.JOB_TAGS", ["job_id", "tag_id"], [], **common),
]

defs = build_definitions(specs, cron_schedule="0 * * * *")
```

Generating specs from a dictionary:

```python
TABLES = {
    "dbo.JOBS": (["id", "job_date"], ["customer_id", "status", "amount"]),
    "dbo.CASES": (["case_id"], ["status", "opened_at", "closed_at"]),
}

specs = [change_tracked_table(table, pk, cols, **common) for table, (pk, cols) in TABLES.items()]
```

You can also build a `ChangeTrackedTable` directly. Then you have to give every name explicitly, because nothing is derived:

```python
import dagster as dg
from sling_change_tracking import ChangeTrackedTable

spec = ChangeTrackedTable(
    table="dbo.JOBS",
    primary_key=["id", "job_date"],
    columns=["customer_id", "status"],
    source_conn="MSSQL_DISPATCH",
    target_conn="SNOWFLAKE_RAW",
    target_object="raw_dispatch.jobs",
    asset_key=dg.AssetKey(["snowflake", "dispatch", "jobs"]),
)
```

## Settings reference

| Setting | Required | Default | Description |
| --- | --- | --- | --- |
| `table` | yes | | Source table as `schema.table`, e.g. `dbo.JOBS`. |
| `primary_key` | yes | | The table's primary key columns. Sling merges on these, so they must match the real key in SQL Server. |
| `columns` | yes | | Non-key columns to copy. `[]` is allowed. Must not repeat key columns. |
| `source_conn` | yes | | Sling connection name for SQL Server. |
| `target_conn` | yes | | Sling connection name for the target. |
| `target_schema` | one of these two | | Target schema. The table name is derived (see below). |
| `target_object` | one of these two | derived | Full target table as `schema.table`. Wins over `target_schema`. |
| `asset_key_prefix` | no | `[]` | Prefix for the derived asset key. |
| `asset_key` | no | derived | Full asset key, as a list. Wins over `asset_key_prefix`. |
| `group_name` | no | none | Dagster asset group. |
| `description` | no | generated | Asset description shown in the UI. |
| `sling_env` | no | `{SLING_LOADED_AT_COLUMN: "true"}` | Sling environment settings for this table's runs. Replaces the default; it isn't merged with it. |
| `target_options` | no | `{}` | Sling `target_options` for this table's stream. |

### Why `columns` must be listed

Listing columns explicitly means:

- **New source columns don't appear in the warehouse unannounced.** Someone has to add them to the config.
- **Sensitive columns stay behind.** Leave out `ssn` or `notes`, and they're never read.
- **A renamed or dropped source column fails the run loudly.** Nothing goes silently null. The version isn't advanced, so after you fix the config, no changes are lost.

## Derived names

When you don't set them, the names are derived like this:

| Name | Rule | `dbo.JOBS`, `target_schema: raw_dispatch`, prefix `[snowflake, dispatch]` |
| --- | --- | --- |
| target table | `{target_schema}.{schema}__{table}`, lowercase | `raw_dispatch.dbo__jobs` |
| asset key | `[*asset_key_prefix, schema, table]`, lowercase | `snowflake/dispatch/dbo/jobs` |
| concurrency pool | `change_tracking_{schema}_{table}`, lowercase | `change_tracking_dbo_jobs` |

The double underscore keeps `dbo.JOBS` and `sales.JOBS` apart in one target schema.

**Matching dbt:** if dbt reads these tables as sources, set each source's `meta.dagster.asset_key` to the same key. Dagster then draws the lineage from the replication asset to your dbt models. See [Using the data downstream](downstream.md#dbt-sources).

## Connections

Sling connections are environment variables. The variable name is the connection name, and its value is a URL.

```bash
# SQL Server: database in the query string, password URL-encoded
export MSSQL_DISPATCH='sqlserver://svc_sling:S3cret%21@sql01.corp.local:1433?database=Dispatch'

# SQL Server named instance
export MSSQL_DISPATCH='sqlserver://svc_sling:S3cret%21@sql01.corp.local/INST2?database=Dispatch'

# SQL Server with encryption off (e.g. a local container)
export MSSQL_LOCAL='sqlserver://sa:Pass%21@localhost:1433?database=Dispatch&encrypt=disable'

# Snowflake with key-pair authentication
export SNOWFLAKE_RAW='snowflake://loader@myorg-myaccount/RAW?warehouse=LOADING&role=LOADER&private_key_path=/secrets/loader.p8'

# Postgres
export PG_RAW='postgres://loader:secret@pg01:5432/analytics?sslmode=require'
```

In the SQL Server URL, the **path is the instance name**, not the database. `sqlserver://…:1433/Dispatch` connects to the login's default database, usually `master`. The run then fails with "Change Tracking is not enabled". Always use `?database=`.

For every connection option, see [Sling's connection docs](https://docs.slingdata.io/connections/database-connections).

In Dagster deployments, set these variables wherever your code location runs, for example the deployment's environment variables or a secrets manager that injects them.

## Sling options per table

### `target_options`

These are passed straight into the Sling stream. For example, to snake_case the column names (`CustomerId` → `customer_id`):

```yaml
tables:
  - table: dbo.STAFF
    primary_key: [StaffId]
    columns: [FirstName, LastName]
    target_options:
      column_casing: snake
```

The primary key and the column names in the config stay as they are in SQL Server (`StaffId`). Only the target column names change.

See [Sling's target options](https://docs.slingdata.io/concepts/replication/target-options) for the full list.

### `sling_env`

These are environment settings for that table's Sling run. The default adds the `_sling_loaded_at` column:

```yaml
sling_env:
  SLING_LOADED_AT_COLUMN: "true"
```

Giving `sling_env` **replaces** the default, so include `SLING_LOADED_AT_COLUMN` if you still want the column:

```yaml
tables:
  - table: dbo.AUDIT_LOG
    primary_key: [audit_id]
    columns: [action, actor]
    sling_env: {}                         # no _sling_loaded_at column

  - table: dbo.JOBS
    primary_key: [id, job_date]
    columns: [status]
    sling_env:
      SLING_LOADED_AT_COLUMN: "true"      # keep the default...
      SLING_ALLOW_EMPTY: "true"           # ...and create the target table even if the source is empty
```

## Validation

Specs are checked when they're built, so mistakes show up when Dagster loads your code, not halfway through a run.

| Mistake | Error |
| --- | --- |
| `table: JOBS` | `table must be 'schema.table', got 'JOBS'` |
| `columns: [opened at]` | `Invalid column 'opened at': use letters, digits and underscores only.` |
| `primary_key: []` | `dbo.JOBS: primary_key must list at least one column` |
| `columns: [id, status]` with `primary_key: [id]` | `dbo.JOBS: columns repeat primary key columns ['id']` |
| neither `target_schema` nor `target_object` | `dbo.JOBS: give target_object or target_schema` |
| two tables with the same asset key | `tables.yaml: duplicate asset keys ['snowflake/dispatch/jobs']` |
| `tables:` empty or missing | `tables.yaml: no tables listed` |

Names must be plain identifiers: letters, digits and underscores, not starting with a digit. They're written into SQL, so anything else is rejected. A table or column whose name has spaces or other characters isn't supported. A view doesn't help, because `CHANGETABLE` only works on base tables.
