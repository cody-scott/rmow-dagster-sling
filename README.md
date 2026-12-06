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

**5. Run it**: `dagster dev -f definitions.py`, then materialize `snowflake/dispatch/dbo/jobs`. The first run copies the whole table. Every run after that merges only what changed.

## As a Dagster component

If you already use dagster-sling's `SlingReplicationCollectionComponent`, change its `type:` and mark the Change Tracking streams in `replication.yaml`. Nothing else changes:

```yaml
# defs/dispatch/defs.yaml
type: sling_change_tracking.ChangeTrackingComponent   # was dagster_sling.SlingReplicationCollectionComponent
attributes:
  connections: {...}                                  # as before
  replications:
    - path: replication.yaml
```

```yaml
# defs/dispatch/replication.yaml
source: MSSQL_DISPATCH
target: SNOWFLAKE_RAW
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
streams:
  dbo.JOBS:
    primary_key: [id, job_date]
    select: [id, job_date, customer_id, status, amount]
    meta: {change_tracking: true}                     # loaded from Change Tracking
  dbo.STATUS_CODES:
    mode: full-refresh                                # a plain Sling stream
```

Every stream becomes its own op and asset, so streams run in parallel. See [Configuration](docs/configuration.md#dagster-component) and [`examples/component/`](examples/component/).

## Documentation

| Guide | What's in it |
| --- | --- |
| [Getting started](docs/getting-started.md) | A full walkthrough, from enabling Change Tracking to the first incremental run, with the output you should see at each step |
| [How it works](docs/how-it-works.md) | How each run decides what to load, what lands in the target, and what each kind of source change looks like there |
| [Configuration](docs/configuration.md) | The Dagster component, and every setting in YAML and Python, with examples |
| [Using the data downstream](docs/downstream.md) | Querying the raw tables, handling soft deletes, dbt sources and incremental models |
| [Operations](docs/operations.md) | Full reloads, retention, adding tables, concurrency, monitoring, and troubleshooting by error message |
| [Recipes](docs/recipes.md) | Several source databases, different schedules per table, a full-reload job, extra columns, other targets |
| [API reference](docs/api.md) | Every public function and class |
| [Development](docs/development.md) | Running the unit and smoke tests, and CI |

## Install

```bash
pip install git+https://github.com/cody-scott/sling-change-tracking.git
```

Needs Python 3.11+, Dagster 1.10+, dagster-sling and Sling 1.6+. The `sling` Python package downloads the Sling binary on first use.
