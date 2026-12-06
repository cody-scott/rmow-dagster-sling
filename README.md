# sling-change-tracking

Replicate SQL Server **Change Tracking** tables to Snowflake (or any other [Sling](https://slingdata.io) target) as [Dagster](https://dagster.io) assets, one asset per table.

Use it for tables that have a primary key but no reliable "last modified" column. Change Tracking records every insert, update and delete, so rows that arrive late are picked up on the next run, even a year late with an old business date. Deletes come through too.

```mermaid
flowchart LR
    subgraph sqlserver["SQL Server"]
        jobs[("dbo.JOBS")]
        ct["Change Tracking<br/>keys + versions of changed rows"]
        jobs -.- ct
    end
    subgraph dagster["Dagster"]
        sched(["Schedule, e.g. hourly"]) --> asset["Asset per table<br/>snowflake/dispatch/dbo/jobs<br/><i>last synced version kept in metadata</i>"]
    end
    subgraph snowflake["Snowflake"]
        raw[("raw_dispatch.dbo__jobs<br/>+ change_op, change_version,<br/>_sling_loaded_at")]
        dbt["dbt models<br/>filter out deletes"]
        raw --> dbt
    end
    asset -- "1 . read versions" --> ct
    asset -- "2 . Sling reads snapshot<br/>or changes" --> jobs
    asset -- "3 . Sling merges<br/>on primary key" --> raw
```

## Quickstart

**1. Turn on Change Tracking** (a DBA runs this once):

```sql
ALTER DATABASE [Dispatch] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 14 DAYS, AUTO_CLEANUP = ON);
ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;
GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];
GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];
```

**2. Set the connections** as environment variables:

```bash
export MSSQL_DISPATCH='sqlserver://svc_sling:<password>@sql01:1433?database=Dispatch'
export SNOWFLAKE_RAW='snowflake://loader@myorg-myaccount/RAW?warehouse=LOADING&role=LOADER&private_key_path=/secrets/loader.p8'
```

**3. List the tables** in `tables.yaml`:

```yaml
defaults:
  source_conn: MSSQL_DISPATCH
  target_conn: SNOWFLAKE_RAW
  target_schema: raw_dispatch
  asset_key_prefix: [snowflake, dispatch]

tables:
  - table: dbo.JOBS
    primary_key: [id, job_date]
    columns: [customer_id, status, amount]
```

**4. Build the Dagster definitions**:

```python
# definitions.py
from sling_change_tracking import build_definitions, load_tables

defs = build_definitions(load_tables("tables.yaml"), cron_schedule="0 * * * *")
```

Using [Dagster Components](https://docs.dagster.io/guides/build/components)? Steps 2 to 4 can live in one `defs.yaml` instead, with the connections inline:

```yaml
# defs/dispatch_change_tracking/defs.yaml
type: sling_change_tracking.ChangeTrackingComponent
attributes:
  connections:
    MSSQL_DISPATCH: {type: sqlserver, host: sql01, database: Dispatch, user: svc_sling, password: "{{ env.MSSQL_PASSWORD }}"}
    SNOWFLAKE_RAW: {type: snowflake, account: myorg-myaccount, user: loader, database: RAW, warehouse: LOADING, role: LOADER, private_key_path: /secrets/loader.p8}
  schedule: {cron: "0 * * * *"}
  defaults: {source_conn: MSSQL_DISPATCH, target_conn: SNOWFLAKE_RAW, target_schema: raw_dispatch, asset_key_prefix: [snowflake, dispatch]}
  tables:
    - {table: dbo.JOBS, primary_key: [id, job_date], columns: [customer_id, status, amount]}
```

See [Configuration](docs/configuration.md#dagster-component-defsyaml).

**5. Run it**: `dagster dev -f definitions.py`, then materialize `snowflake/dispatch/dbo/jobs`. The first run copies the whole table. Every run after that merges only what changed.

## Documentation

| Guide | What's in it |
| --- | --- |
| [Getting started](docs/getting-started.md) | A full walkthrough, from enabling Change Tracking to the first incremental run, with the output you should see at each step |
| [How it works](docs/how-it-works.md) | How each run decides what to load, what lands in the target, and what each kind of source change looks like there |
| [Configuration](docs/configuration.md) | Every setting, in YAML, Python and a Dagster Component `defs.yaml`, with examples |
| [Using the data downstream](docs/downstream.md) | Querying the raw tables, handling soft deletes, dbt sources and incremental models |
| [Operations](docs/operations.md) | Full reloads, retention, adding tables, concurrency, monitoring, and troubleshooting by error message |
| [Recipes](docs/recipes.md) | Several source databases, different schedules per table, a full-reload job, extra columns, other targets |
| [API reference](docs/api.md) | Every public function and class |
| [Development](docs/development.md) | Running the unit and smoke tests, and CI |

## Install

```bash
pip install git+https://github.com/cody-scott/sling-change-tracking.git
```

Needs Python 3.10+, Dagster 1.10+ and Sling 1.6+. The `sling` Python package downloads the Sling binary on first use.
