# Getting started

This walkthrough takes one table from SQL Server to Snowflake. Along the way it shows the first run (a full copy), an incremental run, and a delete.

The example uses a dispatch system: database `Dispatch`, table `dbo.JOBS`, replicated into Snowflake schema `RAW.RAW_DISPATCH`.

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

## 1. Install

```bash
pip install git+https://github.com/cody-scott/sling-change-tracking.git
```

This installs Dagster, the `sling` Python package and PyYAML. The first time Sling runs, it downloads its binary. If the server can't reach GitHub, install the binary yourself and set `SLING_BINARY=/path/to/sling`.

## 2. Turn on Change Tracking

Change Tracking is switched on per database, then per table. A DBA runs this once:

```sql
-- once per database; pick a retention comfortably longer than the gap between runs
ALTER DATABASE [Dispatch] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 14 DAYS, AUTO_CLEANUP = ON);

-- once per table
ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;

-- the login Sling connects as
GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];
GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];
```

The table must have a primary key. Change Tracking can't be enabled without one.

Once your config lists more tables, the package can write these statements for you. See [step 4](#4-check-the-sql-before-running).

## 3. Add the component

`ChangeTrackingComponent` lives in a Dagster project's `defs/` folder, the same as dagster-sling's component. If you don't have a project yet, `uvx create-dagster project my-project` creates one. Then add a folder for the source database with two files.

`defs.yaml` holds the connections and points at the replication file:

```yaml
# defs/dispatch/defs.yaml
type: sling_change_tracking.ChangeTrackingComponent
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
```

`replication.yaml` is a normal Sling replication file. `meta: {change_tracking: true}` marks the stream as Change Tracking:

```yaml
# defs/dispatch/replication.yaml
source: MSSQL_DISPATCH
target: SNOWFLAKE_RAW
env:
  SLING_LOADED_AT_COLUMN: true           # adds a _sling_loaded_at timestamp column
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}   # lands in raw_dispatch.dbo__jobs
  meta:
    dagster: {group: dispatch}
streams:
  dbo.JOBS:
    primary_key: [id, job_date]
    select: [id, job_date, customer_id, status, amount]  # notes is left out on purpose
    meta: {change_tracking: true}
```

You list the columns to copy in `select`, and nothing else is copied. Here `notes` stays behind. A column added to the source later also stays behind until you add it to `select`. [Configuration](configuration.md) covers every setting, and how to give connections as environment variables instead.

## 4. Check the SQL before running

The `preview` command prints the SQL Sling will run. It connects to nothing.

```bash
python -m sling_change_tracking preview defs/dispatch/defs.yaml --last-version 100 --current-version 120
```

```sql
-- ===== dbo.JOBS -> raw_dispatch.dbo__JOBS
-- snapshot (first run / full reload), as of version 120
select
    t.[id],
    t.[job_date],
    t.[customer_id],
    t.[status],
    t.[amount],
    cast('I' as varchar(1)) as change_op,
    cast(120 as bigint) as change_version
from [dbo].[JOBS] as t;

-- changes after version 100, up to 120
select
    changes.[id],
    changes.[job_date],
    t.[customer_id],
    t.[status],
    t.[amount],
    cast(changes.SYS_CHANGE_OPERATION as varchar(1)) as change_op,
    changes.SYS_CHANGE_VERSION                       as change_version
from CHANGETABLE(CHANGES [dbo].[JOBS], 100) as changes
left join [dbo].[JOBS] as t
    on t.[id] = changes.[id]
    and t.[job_date] = changes.[job_date]
where changes.SYS_CHANGE_VERSION <= 120;
```

To check permissions and column names, run both queries once in SSMS as `svc_sling`. Change the version numbers first: use `SELECT CHANGE_TRACKING_CURRENT_VERSION()` for the current version, and `0` for the last version.

The `dba-setup` command writes the step 2 statements for every Change Tracking stream:

```bash
python -m sling_change_tracking dba-setup defs/dispatch/defs.yaml --user svc_sling --retention-days 14
```

```sql
-- Run once per database (skip if Change Tracking is already on):
-- ALTER DATABASE [<database>] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 14 DAYS, AUTO_CLEANUP = ON);

ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;
GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];
GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];
```

## 5. Add a schedule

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

Check that it loads, then start Dagster:

```bash
dg check defs
dg dev
```

You get one asset per stream (`dbo.JOBS` here is `target/dbo/jobs`, the key dagster-sling gives it), each with its own op, `replication__dbo_jobs`. Streams run in parallel, so a failure in one doesn't stop the others.

## 6. First run: a full copy

Open the asset in the Dagster UI and click **Materialize**. There's no previous version yet, so this run copies the whole table:

```text
dbo.JOBS: mode=full-refresh, last_version=None, syncing to version 120
```

The materialization records this metadata:

| Key | Value |
| --- | --- |
| `change_tracking_mode` | `full-refresh` |
| `change_tracking_version` | `120` |
| `change_tracking_previous_version` | `-1` (none) |
| `rows_loaded` | `3` |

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

## 7. Change some data, run again

```sql
-- in SQL Server
UPDATE dbo.JOBS SET status = 'done' WHERE id = 1;
DELETE dbo.JOBS WHERE id = 2;
INSERT dbo.JOBS VALUES (4, '2025-11-15', 42, 'open', 300.00, NULL);  -- a year-old job, entered late
```

Materialize again. This time only the changes are read, then merged on the primary key:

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

[Using the data downstream](downstream.md) shows how to do this in dbt.

## 8. Run it on a schedule

Turn on `dispatch_hourly` in the UI under **Automation**. Make sure runs keep happening well inside the retention period (14 days here). If runs stop for longer than that, the next run fails and asks for a full reload. See [Operations](operations.md#retention-exceeded).

## Next steps

- [How it works](how-it-works.md): what each run does, and how every kind of source change appears in the target.
- [Recipes](recipes.md): several databases, per-table schedules, a one-click full reload.
