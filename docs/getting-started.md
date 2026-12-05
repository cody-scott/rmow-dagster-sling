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

## 3. Describe the connections and tables

Sling reads each connection from an environment variable that holds a URL. The variable's name is the connection name.

```bash
export MSSQL_DISPATCH='sqlserver://svc_sling:S3cret%21@sql01.corp.local:1433?database=Dispatch'
export SNOWFLAKE_RAW='snowflake://loader@myorg-myaccount/RAW?warehouse=LOADING&role=LOADER&private_key_path=/secrets/loader.p8'
```

Two details trip people up:

- **The SQL Server database goes in `?database=`.** If you put it in the path (`…:1433/Dispatch`), the driver reads `Dispatch` as an *instance* name and connects to the login's default database. The run then fails with "Change Tracking is not enabled".
- **Special characters in passwords must be URL-encoded.** For example, `!` is `%21` and `@` is `%40`.

Now list the table in `tables.yaml`:

```yaml
defaults:
  source_conn: MSSQL_DISPATCH          # connection names from above
  target_conn: SNOWFLAKE_RAW
  target_schema: raw_dispatch          # lands in raw_dispatch.dbo__jobs
  asset_key_prefix: [snowflake, dispatch]
  group_name: dispatch

tables:
  - table: dbo.JOBS
    primary_key: [id, job_date]
    columns: [customer_id, status, amount]   # notes is left out on purpose
```

You list the columns to copy, and nothing else is copied. Here `notes` stays behind. A column added to the source later also stays behind until you add it to the config. [Configuration](configuration.md) covers every setting.

## 4. Check the SQL before running

The `preview` command prints the SQL Sling will run. It connects to nothing.

```bash
python -m sling_change_tracking preview tables.yaml --last-version 100 --current-version 120
```

```sql
-- ===== dbo.JOBS -> raw_dispatch.dbo__jobs  (asset snowflake/dispatch/dbo/jobs)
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

The `dba-setup` command writes the step 2 statements for every table in the file:

```bash
python -m sling_change_tracking dba-setup tables.yaml --user svc_sling --retention-days 14
```

```sql
-- Run once per database (skip if Change Tracking is already on):
-- ALTER DATABASE [<database>] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 14 DAYS, AUTO_CLEANUP = ON);

ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;
GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];
GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];
```

## 5. Wire it into Dagster

```python
# definitions.py
from pathlib import Path

from sling_change_tracking import build_definitions, load_tables

defs = build_definitions(
    load_tables(Path(__file__).parent / "tables.yaml"),
    cron_schedule="0 * * * *",              # hourly
    schedule_name="dispatch_hourly",
)
```

This gives you one asset per table, `snowflake/dispatch/dbo/jobs`, and a schedule that materializes all of them. Each table runs as its own step, so a failure in one table doesn't stop the others.

```bash
dagster dev -f definitions.py
```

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

Every snapshot row has `change_op = 'I'` and the version the snapshot started from. The table also has a `_sling_loaded_at` timestamp column.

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
