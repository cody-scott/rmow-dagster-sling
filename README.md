# rmow-dagster-sling

A drop-in [dagster-sling](https://docs.dagster.io/integrations/libraries/sling) component that runs every [Sling](https://slingdata.io) stream as its own [Dagster](https://dagster.io) op and asset, with SQL Server Change Tracking support.

Use it for every Sling load in Dagster. It reads the same `defs.yaml` and `replication.yaml` as dagster-sling's `SlingReplicationCollectionComponent`, and adds two things:

- **Every stream is its own op and asset.** dagster-sling runs a whole replication file as one op, so streams wait on each other and one failure stops the rest. Here streams run in parallel, fail on their own, and can be re-run on their own.
- **Optional SQL Server Change Tracking streams.** Add `meta: {change_tracking: true}` to a stream, and it loads a full snapshot on the first run, then only the rows inserted, updated or deleted since the last run. Use it for tables with a primary key but no reliable "last modified" column. See [Change Tracking](docs/change-tracking/index.md).

You don't need Change Tracking to use the package. A replication with only plain Sling streams works as it does in dagster-sling, with one op per stream.

```mermaid
flowchart LR
    subgraph sources["Sources"]
        pg[("Postgres<br/>public.orders")]
        lookup[("SQL Server<br/>dbo.STATUS_CODES")]
        jobs[("SQL Server<br/>dbo.JOBS<br/>+ Change Tracking")]
    end
    subgraph dagster["Dagster: one replication.yaml"]
        sched(["Schedule, e.g. hourly"])
        op1["op + asset<br/>replication__public_orders"]
        op2["op + asset<br/>replication__dbo_status_codes"]
        op3["op + asset<br/>replication__dbo_jobs<br/><i>last synced version in metadata</i>"]
        sched --> op1 & op2 & op3
    end
    subgraph target["Snowflake (or any Sling target)"]
        t1[("raw.public__orders")]
        t2[("raw.dbo__status_codes")]
        t3[("raw.dbo__jobs<br/>+ change_op, change_version")]
    end
    pg -- "Sling incremental" --> op1 --> t1
    lookup -- "Sling full-refresh" --> op2 --> t2
    jobs -- "snapshot, then<br/>only the changes" --> op3 --> t3
```

## Differences from dagster-sling

- **One op per stream.** Op names are `{op.name or replication file stem}__{stream}`, for example `replication__dbo_jobs`. Asset keys, groups, descriptions, `translation` and `include_metadata` are unchanged, so materialization history and lineage carry over when you switch.
- **Change Tracking streams**, for streams with `meta.change_tracking: true`.
- Nothing else. There are no new attributes and no new YAML keys outside `meta`.

## Quickstart

**1. Add the component** to your Dagster project's `defs/` folder. If you already use dagster-sling's component, change only the module prefix of its `type:`:

```yaml
# defs/dispatch/defs.yaml
type: rmow_dagster_sling.SlingReplicationCollectionComponent   # was dagster_sling.SlingReplicationCollectionComponent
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

**2. Write a normal Sling replication file.** Each stream becomes its own op and asset:

```yaml
# defs/dispatch/replication.yaml
source: MSSQL_DISPATCH
target: SNOWFLAKE_RAW
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
streams:
  dbo.STATUS_CODES:
    mode: full-refresh                                # plain Sling stream
  dbo.CUSTOMERS:
    mode: incremental                                 # plain Sling stream
    primary_key: [customer_id]
    update_key: modified_at
```

**3. Run it**: `dg dev` (or `dagster dev`), then materialize the assets. The two streams run in parallel, in ops `replication__dbo_status_codes` and `replication__dbo_customers`.

**4. Optionally, add a Change Tracking stream.** A DBA turns Change Tracking on for the table (see [Change Tracking](docs/change-tracking/index.md#dba-setup)), and you mark the stream:

```yaml
  dbo.JOBS:
    primary_key: [id, job_date]
    meta: {change_tracking: true}                     # every column; or select: [a, b] / [-x, -y]
```

The first run copies the whole table. Every run after that merges only what changed, deletes included.

The component has no schedule, the same as dagster-sling's. Add one beside it (see [Configuration](docs/configuration.md#schedules)). A full example is in [`examples/component/`](examples/component/).

## Documentation

| Guide | What's in it |
| --- | --- |
| [Getting started](docs/getting-started.md) | A walkthrough: plain streams in their own ops first, then a Change Tracking stream, with the output at each step |
| [Configuration](docs/configuration.md) | `defs.yaml`, `replication.yaml`, op names, asset keys, schedules, connections and Sling options |
| [Operations](docs/operations.md) | Adding and removing streams, re-running one stream, concurrency and monitoring |
| [Recipes](docs/recipes.md) | Several source databases, different schedules per stream, other targets, Change Tracking customizations |
| [API reference](docs/api.md) | The component, its extension points, and the Change Tracking classes and constants |
| [Development](docs/development.md) | Running the unit and smoke tests, and CI |
| **Change Tracking** | |
| [Overview and setup](docs/change-tracking/index.md) | When to use it, DBA setup, stream settings, choosing columns, schema drift and validation |
| [How it works](docs/change-tracking/how-it-works.md) | How each run decides what to load, what lands in the target, and how each kind of source change looks there |
| [Using the data downstream](docs/change-tracking/downstream.md) | Querying the raw tables, soft deletes, dbt sources and incremental models |
| [Operations](docs/change-tracking/operations.md) | Checking the last synced version, full reloads, retention, restores, and troubleshooting by error message |

## Install

uv add git+https://github.com/cody-scott/rmow-dagster-sling.git
pip install git+https://github.com/cody-scott/rmow-dagster-sling.git
```

Needs Python 3.11+, Dagster 1.10+, dagster-sling and Sling 1.6+. The `sling` Python package downloads the Sling binary on first use.
