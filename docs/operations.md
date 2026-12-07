# Operations

Day-to-day tasks that apply to every stream. Change Tracking streams have a few more (full reloads, retention, restores): see [Operating Change Tracking streams](change-tracking/operations.md).

- [Adding a stream](#adding-a-stream)
- [Removing a stream](#removing-a-stream)
- [Re-running one stream](#re-running-one-stream)
- [Choosing a schedule](#choosing-a-schedule)
- [Concurrency](#concurrency)
- [Monitoring](#monitoring)
- [Troubleshooting](#troubleshooting)

## Adding a stream

Add it to `replication.yaml` and deploy:

```yaml
streams:
  dbo.INVOICES:
    mode: incremental
    primary_key: [invoice_id]
    update_key: modified_at
```

It gets its own op and asset (`replication__dbo_invoices` here), and the other streams' ops and assets are untouched. If a schedule selects the replication's assets by group, give the stream that group (in `defaults.meta.dagster.group` or on the stream) and the schedule picks it up.

For a Change Tracking stream, a DBA also has to enable Change Tracking on the table first. See [Adding a Change Tracking table](change-tracking/operations.md#adding-a-change-tracking-table).

## Removing a stream

Take it out of `replication.yaml` and deploy. Its op and asset disappear. The target table and the asset's history in Dagster stay until you remove them. For a Change Tracking stream, see also [Removing a Change Tracking table](change-tracking/operations.md#removing-a-change-tracking-table).

## Re-running one stream

Every stream is its own op and asset, so you can re-run one without touching the others.

**In the Dagster UI:** open the asset and click **Materialize**, or select several assets in the graph and materialize just those. After a failed run, **Re-execute from failure** re-runs only the streams that failed.

**From the command line:** `-o` takes the stream's op name (see [One op per stream](configuration.md#one-op-per-stream)):

```bash
dagster job execute -m my_project.definitions -j __ASSET_JOB -o replication__dbo_jobs
```

`dagster job execute` runs in the terminal, against the instance in `$DAGSTER_HOME`, so that instance must be the one that holds the asset's history.

## Choosing a schedule

The schedule lives beside the component (see [Configuration](configuration.md#schedules)). Common cron strings: `*/15 * * * *` (every 15 minutes), `0 * * * *` (hourly), `0 2 * * *` (nightly at 02:00). Different streams can run on different schedules. See [Recipes](recipes.md#different-schedules-for-different-streams).

Change Tracking streams must also run well inside the database's Change Tracking retention. See [Choosing a schedule and retention](change-tracking/operations.md#choosing-a-schedule-and-retention).

## Concurrency

Every stream's op runs in parallel with the others, up to the limits of your run launcher and executor. To limit how many run at once, for example to go easy on a source database, put the ops in a [concurrency pool](https://docs.dagster.io/guides/operate/managing-concurrency) with the replication's `op.pool`, as in dagster-sling, and limit it:

```yaml
# defs.yaml
replications:
  - path: replication.yaml
    op: {pool: dispatch_sling}
```

```bash
dagster instance concurrency set dispatch_sling 1
```

A pool applies to every stream of the replication, so a limit of 1 runs that replication's streams one at a time. Leave pools out if you don't need a limit.

## Monitoring

Things worth alerting on:

| Signal | How |
| --- | --- |
| A stream's runs are failing | Dagster run-failure alerts, or a `run_failure_sensor` |
| A stream hasn't loaded lately | A freshness check on the asset (below) |
| A Change Tracking stream is falling behind | See [Monitoring](change-tracking/operations.md#monitoring) |

Because each stream is its own asset, a failure or a stale asset points straight at the table.

A freshness policy that marks an asset as failing if it hasn't materialized in 3 hours:

```python
# my_project/definitions.py
from datetime import timedelta
from pathlib import Path

import dagster as dg

policy = dg.FreshnessPolicy.time_window(warn_window=timedelta(hours=2), fail_window=timedelta(hours=3))


@dg.definitions
def defs():
    loaded = dg.load_from_defs_folder(path_within_project=Path(__file__).parent)
    return loaded.map_resolved_asset_specs(
        func=lambda spec: spec.replace_attributes(freshness_policy=policy),
        selection=dg.AssetSelection.groups("dispatch"),
    )
```

Dagster shows each asset's freshness in the UI, and you can alert on it. This uses Dagster's newer freshness policies, and was checked with Dagster 1.13.

With `include_metadata: [row_count]` on the replication, each materialization also records `dagster/row_count`, the target table's row count after the run.

## Troubleshooting

A failing stream fails only its own op. The error is in that op's logs in the run, and is Sling's error for a plain stream. For the errors a Change Tracking stream can raise, see [Troubleshooting](change-tracking/operations.md#troubleshooting).

### `Could not download sling binary`

The server can't reach GitHub to download Sling. Install the binary yourself and set `SLING_BINARY=/path/to/sling`.

### The target table is missing after a run

The source returned no rows. Sling doesn't create a table for an empty stream. To create it anyway, set `SLING_ALLOW_EMPTY: true` in the replication's `env` (see [Sling options](configuration.md#sling-options)).
