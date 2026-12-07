# Getting started

This walkthrough loads a dispatch system's SQL Server database into Snowflake. It starts with two plain Sling streams, each in its own op, then adds a table loaded from SQL Server Change Tracking.

The example uses database `Dispatch`, replicated into Snowflake schema `RAW.RAW_DISPATCH`. If you only need plain Sling streams, stop after [step 5](#5-run-it).

## 1. Install

```bash
pip install git+https://github.com/cody-scott/rmow-dagster-sling.git
```

This installs Dagster, dagster-sling, the `sling` Python package and PyYAML. The first time Sling runs, it downloads its binary. If the server can't reach GitHub, install the binary yourself and set `SLING_BINARY=/path/to/sling`.

## 2. Add the component

The component lives in a Dagster project's `defs/` folder, the same as dagster-sling's. If you don't have a project yet, `uvx create-dagster project my-project` creates one. You can scaffold the folder with `dg scaffold defs rmow_dagster_sling.SlingReplicationCollectionComponent dispatch`, or write the two files yourself.

`defs.yaml` holds the connections and points at the replication file:

```yaml
# defs/dispatch/defs.yaml
type: rmow_dagster_sling.SlingReplicationCollectionComponent
attributes:
  connections:
    MSSQL_DISPATCH:
      type: sqlserver
      host: sql01.corp.local
      port: 1433
      database: Dispatch                 # always set; without it Sling connects to the login's default database
      user: svc_sling
      password: "{{ env.MSSQL_PASSWORD }}"
    SNOWFLAKE_RAW:
      type: snowflake
      account: myorg-myaccount
      user: loader
      database: RAW
      warehouse: LOADING
      role: LOADER
      private_key_path: "{{ env.SNOWFLAKE_PRIVATE_KEY_PATH }}"
  replications:
    - path: replication.yaml
      include_metadata: [row_count]      # records the target's row count after each run
```

If you already use dagster-sling's component, this is the same file with a different module prefix on `type:`.

## 3. Write the replication file

`replication.yaml` is a normal Sling replication file. Start with two plain streams: a small lookup table copied in full, and a customers table loaded by its `modified_at` column:

```yaml
# defs/dispatch/replication.yaml
source: MSSQL_DISPATCH
target: SNOWFLAKE_RAW
env:
  SLING_LOADED_AT_COLUMN: true           # adds a _sling_loaded_at timestamp column
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}   # dbo.CUSTOMERS lands in raw_dispatch.dbo__customers
  meta:
    dagster: {group: dispatch}
streams:
  dbo.STATUS_CODES:
    mode: full-refresh
  dbo.CUSTOMERS:
    mode: incremental
    primary_key: [customer_id]
    update_key: modified_at
```

[Configuration](configuration.md) covers every setting, and how to give connections as environment variables instead.

## 4. Add a schedule

The component has no schedule, the same as dagster-sling's. Add one in a file beside the component's folder, not inside it:

```python
# defs/dispatch_schedules.py
import dagster as dg

dispatch_hourly = dg.ScheduleDefinition(
    name="dispatch_hourly",
    target=dg.AssetSelection.groups("dispatch"),
    cron_schedule="0 * * * *",
)
```

## 5. Run it

Check that the definitions load, then start Dagster:

```bash
dg check defs
dg dev
```

You get one asset per stream, with the keys dagster-sling gives them: `target/dbo/status_codes` and `target/dbo/customers`. Each has its own op, `replication__dbo_status_codes` and `replication__dbo_customers`. With dagster-sling's component, both streams would share one op.

Select both assets in the UI and click **Materialize**. The two ops run in parallel. If one fails, the other still loads, and you can re-run just the failed one (see [Re-running one stream](operations.md#re-running-one-stream)).

Turn on `dispatch_hourly` under **Automation** to load them every hour. That's all a plain-Sling setup needs. The rest of this page adds a Change Tracking stream.

## 6. Turn on Change Tracking for a table

Change Tracking suits tables with a primary key but no reliable "last modified" column, or where you need deletes. See [When to use it](change-tracking/index.md#when-to-use-it). This example uses `dbo.JOBS`:

```sql
-- the source table
CREATE TABLE dbo.JOBS (
    id          int           NOT NULL,
    job_date    date          NOT NULL,
    customer_id int           NOT NULL,
    status      varchar(20)   NULL,
    amount      decimal(12,2) NULL,
    notes       varchar(max)  NULL,
    CONSTRAINT pk_jobs PRIMARY KEY (id, job_date)
);
```

A DBA runs this once:

```sql
-- once per database; pick a retention comfortably longer than the gap between runs
ALTER DATABASE [Dispatch] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 14 DAYS, AUTO_CLEANUP = ON);

-- once per table
ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;

-- the login Sling connects as
GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];
GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];
```

The table must have a primary key. Change Tracking can't be enabled without one. Once you have more Change Tracking streams, `python -m rmow_dagster_sling dba-setup defs/dispatch/defs.yaml --user svc_sling` prints these statements for all of them (see [Command line](change-tracking/index.md#command-line)).

## 7. Add the Change Tracking stream

Add the table to `replication.yaml`. `meta: {change_tracking: true}` marks it as a Change Tracking stream:

```yaml
streams:
  dbo.STATUS_CODES:
    mode: full-refresh
  dbo.CUSTOMERS:
    mode: incremental
    primary_key: [customer_id]
    update_key: modified_at
  dbo.JOBS:
    primary_key: [id, job_date]
    select: [id, job_date, customer_id, status, amount]  # notes is left out on purpose
    meta: {change_tracking: true}
```

You list the columns to copy in `select`, and nothing else is copied. Here `notes` stays behind. A column added to the source later also stays behind until you add it to `select`. Leave `select` out to copy every column. See [Choosing columns](change-tracking/index.md#choosing-columns).

The new stream gets its own asset, `target/dbo/jobs`, and op, `replication__dbo_jobs`. It's in the `dispatch` group, so the hourly schedule picks it up.

## 8. First Change Tracking run: a full copy

Reload the definitions in the Dagster UI, open the new `dbo.JOBS` asset, and click **Materialize**. There's no previous version yet, so this run copies the whole table:

```text
dbo.JOBS: mode=full-refresh, last_version=None, syncing to version 120
```

The materialization records this metadata:

| Key | Value |
| --- | --- |
| `change_tracking_mode` | `full-refresh` |
| `change_tracking_version` | `120` |
| `change_tracking_previous_version` | `-1` (none) |
| `dagster/row_count` | `3` |

And in Snowflake:

```sql
select id, job_date, status, amount, change_op, change_version
from raw_dispatch.dbo__jobs order by id;
```

| ID | JOB_DATE | STATUS | AMOUNT | CHANGE_OP | CHANGE_VERSION |
| --- | --- | --- | --- | --- | --- |
| 1 | 2026-12-01 | open | 100.00 | I | 120 |
| 2 | 2026-12-02 | open | 250.00 | I | 120 |
| 3 | 2026-12-03 | done | 75.00 | I | 120 |

Every snapshot row has `change_op = 'I'` and the version the snapshot started from. The table also has a `_sling_loaded_at` timestamp column, from `SLING_LOADED_AT_COLUMN` in the replication's `env`.

## 9. Change some data, run again

```sql
-- in SQL Server
UPDATE dbo.JOBS SET status = 'done' WHERE id = 1;
DELETE dbo.JOBS WHERE id = 2;
INSERT dbo.JOBS VALUES (4, '2025-11-15', 42, 'open', 300.00, NULL);  -- a year-old job, entered late
```

Materialize again. This time only the changes are read, then merged on the primary key. The SQL each run sends to SQL Server is in the run's debug logs.

```text
dbo.JOBS: mode=incremental, last_version=120, syncing to version 123
```

| ID | JOB_DATE | STATUS | AMOUNT | CHANGE_OP | CHANGE_VERSION |
| --- | --- | --- | --- | --- | --- |
| 1 | 2026-12-01 | done | 100.00 | U | 121 |
| 2 | 2026-12-02 | *null* | *null* | D | 122 |
| 3 | 2026-12-03 | done | 75.00 | I | 120 |
| 4 | 2025-11-15 | open | 300.00 | I | 123 |

What happened to each row:

- **Row 1** was updated in place.
- **Row 2** is a *soft delete*. Its key stays, `change_op` is `D`, and the data columns are null, because Change Tracking doesn't keep deleted values.
- **Row 3** didn't change, so it wasn't touched.
- **Row 4** arrived even though its business date is a year old. A query filtering on a "modified" or business date would have missed it.

To get the table's current contents, filter out the deletes:

```sql
select * from raw_dispatch.dbo__jobs where change_op <> 'D';
```

[Using the data downstream](change-tracking/downstream.md) shows how to do this in dbt.

## 10. Keep it inside retention

The hourly schedule from step 4 already runs `dbo.JOBS`. Make sure runs keep happening well inside the retention period (14 days here). If runs stop for longer than that, the next run fails and asks for a full reload. See [Retention exceeded](change-tracking/operations.md#retention-exceeded).

## Next steps

- [Configuration](configuration.md): every setting, op names, asset keys and connections.
- [Recipes](recipes.md): several databases, per-stream schedules, other targets.
- [How Change Tracking works](change-tracking/how-it-works.md): what each run does, and how every kind of source change appears in the target.
