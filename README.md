# sling-change-tracking

Replicate SQL Server **Change Tracking** tables to Snowflake (or any other [Sling](https://slingdata.io) target) as [Dagster](https://dagster.io) assets, one asset per table, through a drop-in replacement for dagster-sling's component.

Use it for tables that have a primary key but no reliable "last modified" column. Change Tracking records every insert, update and delete, so rows that arrive late are picked up on the next run, even a year late with an old business date. Deletes come through too.

```mermaid
flowchart LR
    subgraph sqlserver["SQL Server"]
        jobs[("dbo.JOBS")]
        ct["Change Tracking<br/>keys + versions of changed rows"]
        jobs -.- ct
    end
    subgraph dagster["Dagster"]
        sched(["Schedule, e.g. hourly"]) --> asset["Asset + op per stream<br/>from replication.yaml<br/><i>last synced version kept in metadata</i>"]
    end
    subgraph snowflake["Snowflake"]
        raw[("raw_dispatch.dbo__jobs<br/>+ change_op, change_version")]
        dbt["dbt models<br/>filter out deletes"]
        raw --> dbt
    end
    asset -- "1 . read versions" --> ct
    asset -- "2 . Sling reads snapshot<br/>or changes" --> jobs
    asset -- "3 . Sling merges<br/>on primary key" --> raw
```

## Quickstart

`ChangeTrackingComponent` is a drop-in replacement for dagster-sling's `SlingReplicationCollectionComponent`. It reads the same `defs.yaml` and `replication.yaml`, and you mark the Change Tracking streams with `meta`.

**1. Turn on Change Tracking** (a DBA runs this once):

```sql
ALTER DATABASE [Dispatch] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 14 DAYS, AUTO_CLEANUP = ON);
ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;
GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];
GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];
```

**2. Add the component** to your Dagster project's `defs/` folder. If you already use dagster-sling's component, change only its `type:`:

```yaml
# defs/dispatch/defs.yaml
type: sling_change_tracking.ChangeTrackingComponent   # was dagster_sling.SlingReplicationCollectionComponent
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
```

**3. Mark the Change Tracking streams** in the replication file:

```yaml
# defs/dispatch/replication.yaml
source: MSSQL_DISPATCH
target: SNOWFLAKE_RAW
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
streams:
  dbo.JOBS:
    primary_key: [id, job_date]
    meta: {change_tracking: true}                     # loaded from Change Tracking, every column
  dbo.CASES:
    primary_key: [case_id]
    select: [-notes]                                  # every column but notes
    meta: {change_tracking: true}
  dbo.STATUS_CODES:
    mode: full-refresh                                # a plain Sling stream
```

**4. Run it**: `dg dev` (or `dagster dev`), then materialize the `dbo.JOBS` asset. The first run copies the whole table. Every run after that merges only what changed.

Every stream becomes its own op and asset, so streams run in parallel and one failing doesn't stop the others. The component has no schedule, the same as dagster-sling's. Add one beside it (see [Configuration](docs/configuration.md#schedules)). A full example is in [`examples/component/`](examples/component/).

## Documentation

| Guide | What's in it |
| --- | --- |
| [Getting started](docs/getting-started.md) | A full walkthrough, from enabling Change Tracking to the first incremental run, with the output you should see at each step |
| [How it works](docs/how-it-works.md) | How each run decides what to load, what lands in the target, and what each kind of source change looks like there |
| [Configuration](docs/configuration.md) | The component's `defs.yaml` and `replication.yaml`, every stream setting, schedules and connections |
| [Using the data downstream](docs/downstream.md) | Querying the raw tables, handling soft deletes, dbt sources and incremental models |
| [Operations](docs/operations.md) | Full reloads, retention, adding streams, concurrency, monitoring, and troubleshooting by error message |
| [Recipes](docs/recipes.md) | Several source databases, different schedules per stream, a full-reload job, extra columns, other targets |
| [API reference](docs/api.md) | The component, its extension points, and every public class and constant |
| [Development](docs/development.md) | Running the unit and smoke tests, and CI |

## Install

```bash
pip install git+https://github.com/cody-scott/sling-change-tracking.git
```

Needs Python 3.11+, Dagster 1.10+, dagster-sling and Sling 1.6+. The `sling` Python package downloads the Sling binary on first use.
