# Operating Change Tracking streams

What to do day to day, and when something goes wrong, for streams with `meta.change_tracking: true`. For what applies to every stream (adding and removing streams, re-running one, concurrency, monitoring), see [Operations](../operations.md).

- [Checking what a table last synced](#checking-what-a-table-last-synced)
- [Full reload](#full-reload)
- [Retention exceeded](#retention-exceeded)
- [Source restored or failed over](#source-restored-or-failed-over)
- [Target table recreated](#target-table-recreated)
- [Adding a Change Tracking table](#adding-a-change-tracking-table)
- [Adding or removing a column](#adding-or-removing-a-column)
- [Removing a Change Tracking table](#removing-a-change-tracking-table)
- [Choosing a schedule and retention](#choosing-a-schedule-and-retention)
- [Full reloads and concurrency](#full-reloads-and-concurrency)
- [Monitoring](#monitoring)
- [Troubleshooting](#troubleshooting)

## Checking what a table last synced

Every successful run records this metadata on the asset's materialization. You can see it in the Dagster UI, on the asset page under **Materializations**.

| Key | Example | Meaning |
| --- | --- | --- |
| `change_tracking_version` | `48211` | The version this run synced up to. The next run starts after it. |
| `change_tracking_previous_version` | `48190` | Where this run started. `-1` means it was a first run. |
| `change_tracking_mode` | `incremental` | `incremental`, or `full-refresh` for a snapshot. |

With `include_metadata: [row_count]` on the replication, dagster-sling also records `dagster/row_count`, the target table's row count after the run.

The run log also has a line per table:

```text
dbo.JOBS: mode=incremental, last_version=48190, syncing to version 48211
```

To read the version in code, for example in a sensor or a health check:

```python
import dagster as dg
from rmow_dagster_sling import VERSION_KEY

instance = dg.DagsterInstance.get()
event = instance.get_latest_materialization_event(dg.AssetKey(["target", "dbo", "jobs"]))
version = event.asset_materialization.metadata[VERSION_KEY].value if event else None
```

To compare it with the source:

```sql
SELECT CHANGE_TRACKING_CURRENT_VERSION()                              AS current_version,
       CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('dbo.JOBS'))       AS oldest_kept_version;
```

## Full reload

A full reload rebuilds the target table from a fresh snapshot. Use it when:

- the run failed because retention was exceeded;
- the run failed because the source's version went backwards (a restore or failover);
- the target table was dropped, truncated, recreated or edited by hand;
- you want to clear out soft-deleted rows;
- you changed `select` and want the existing rows filled in too.

Launch the asset with the run tag `change_tracking/full_reload=true`. The value isn't case-sensitive; any value other than `true` is ignored.

**In the Dagster UI:** open the asset, open the dropdown next to **Materialize**, and choose **Open launchpad**. Under **Tags**, add `change_tracking/full_reload` = `true`, then launch.

**From the command line:**

```bash
# one stream: -o takes the stream's op name
dagster job execute -m my_project.definitions -j __ASSET_JOB \
    --tags '{"change_tracking/full_reload": "true"}' \
    -o replication__dbo_jobs

# every stream
dagster job execute -m my_project.definitions -j __ASSET_JOB \
    --tags '{"change_tracking/full_reload": "true"}'
```

`dagster job execute` runs in the terminal, against the instance in `$DAGSTER_HOME`, so that instance must be the one that holds the asset's history. (`dagster asset materialize` has no `--tags` option.)

**As a job you can launch with one click:** see [A full-reload job](#a-full-reload-job) below.

After a full reload, normal incremental runs continue from the version the reload recorded. Downstream incremental models will re-merge every row. See [Using the data downstream](downstream.md#after-a-full-reload).

### A full-reload job

A job with the full-reload tag already set lets anyone reload from the UI with one click, without typing tags:

```python
# defs/dispatch_jobs.py
import dagster as dg
from rmow_dagster_sling import FULL_RELOAD_TAG

dispatch_full_reload = dg.define_asset_job(
    name="dispatch_full_reload",
    selection=dg.AssetSelection.groups("dispatch"),
    tags={FULL_RELOAD_TAG: "true"},
    description="Rebuild the selected Change Tracking tables from a fresh snapshot.",
)
```

In the UI, open **Jobs → dispatch_full_reload**. Materialize everything, or pick the streams you want in the asset graph. Plain streams in the selection ignore the tag and run as usual.

## Retention exceeded

SQL Server keeps change history for the database's `CHANGE_RETENTION` period, then cleans it up. If a table hasn't synced for longer than that, some of its changes may be gone, and the run stops rather than load a partial set:

```text
dbo.JOBS: last synced CT version 48190 is older than the oldest retained version 50112,
so changes may have been lost. Re-run with tag change_tracking/full_reload=true to reload the table.
```

Only that stream's op fails; the others load as usual. To recover, run a [full reload](#full-reload) of that table.

The same failure appears if someone disables and re-enables Change Tracking on the table after changes were made, because that also throws away its history.

Nothing can detect changes cleaned up between a run's retention check and its change query, which run on separate connections. That only matters when a table's last sync is right at the retention edge, after an outage about as long as `CHANGE_RETENTION`. Keep retention well above the longest outage you expect (see [Choosing a schedule and retention](#choosing-a-schedule-and-retention)).

## Source restored or failed over

If the source database is restored from a backup, failed over to a replica that's behind, or the connection is pointed at another server, SQL Server's current version can be lower than the version Dagster last recorded. The changes since then can't be trusted, and the target may hold rows the source no longer has, so the run stops:

```text
dbo.JOBS: last synced CT version 48211 is newer than the source's current version 47950.
The database was probably restored from a backup, failed over, or the connection points at
another server, so the target may no longer match the source. Re-run with tag
change_tracking/full_reload=true to reload the table.
```

Check that the connection points at the right server, then run a [full reload](#full-reload).

This only catches the case where the version went backwards. A restore to a point whose version has since moved past the recorded one can't be told apart from normal progress, so after any restore or failover, run a full reload of the affected tables.

## Target table recreated

The last synced version lives in Dagster, not in the target. If the target table is dropped, truncated, or `object` is pointed at a new table, the next run is still incremental: Sling creates the table holding only the changes since the last run, and the run succeeds. Nothing flags it.

Whenever you recreate or repoint a target, run a [full reload](#full-reload) of that stream.

## Adding a Change Tracking table

1. Add it as a stream in `replication.yaml`, with `meta.change_tracking: true`:

   ```yaml
     dbo.INVOICES:
       primary_key: [invoice_id]
       select: [invoice_id, job_id, issued_on, total]
       meta: {change_tracking: true}
   ```

2. Have a DBA enable Change Tracking on it and grant access. To print the statements:

   ```bash
   python -m rmow_dagster_sling dba-setup defs/dispatch/defs.yaml --user svc_sling
   ```

3. Deploy. Its first run is a snapshot. The SQL it ran is in the run's debug logs.

## Adding or removing a column

What to do depends on the stream's `select` (see [Choosing columns](index.md#choosing-columns)).

**`select` missing, or exclusions only (`[-notes]`).** Columns are read from the table on each run, so source changes need no deploy:

- *A column is added to the source.* The next run replicates it. Sling adds it to the target, and rows loaded earlier hold null in it until they change. To fill it in for every row, run a [full reload](#full-reload).
- *A column is dropped from the source.* The target column stays and is null in new rows. Drop it in the target if you don't want it.
- *A column is renamed.* Both of the above: the new name is added, and the old name is null from then on.
- *You want to stop replicating a column.* Add `-name` to `select` and deploy. The target column stays, but isn't updated any more.

**An explicit list (`[a, b]`).**

- *Adding a column:* add it to `select` and deploy. Rows that change from now on get it filled in. Rows loaded earlier hold null until a [full reload](#full-reload).
- *Removing a column:* take it out of `select` and deploy. The target column stays, but it isn't updated any more.
- *A source column renamed or dropped while it's still in `select`:* runs for that stream fail with an "Invalid column name" error from SQL Server. Because the version isn't advanced, no changes are lost. Update `select`, deploy, and the next run catches up.

Renaming or dropping a primary key column always fails the run, whatever `select` says. Update `primary_key` and run a full reload.

## Removing a Change Tracking table

Remove the stream as for any stream (see [Removing a stream](../operations.md#removing-a-stream)). Then ask a DBA to disable Change Tracking on the table when nothing else uses it:

```sql
ALTER TABLE [dbo].[OLD_TABLE] DISABLE CHANGE_TRACKING;
```

## Choosing a schedule and retention

- **Run often compared with retention.** With hourly runs and 14 days' retention, a broken pipeline can stay down for nearly two weeks without needing a full reload.
- **Keep retention well above your longest expected outage.** A table that resumes right at the retention edge can lose changes that are cleaned up during the run (see [Retention exceeded](#retention-exceeded)). Leave days of margin, not hours.
- **Longer retention costs little.** The history lives in internal tables that grow with the number of changes, not the size of the table. 7 to 14 days is common.
- **Runs are cheap when nothing changed.** A run with no changes reads two version numbers, runs one empty query, and writes nothing.

Schedules themselves work as for any stream. See [Choosing a schedule](../operations.md#choosing-a-schedule).

## Full reloads and concurrency

Two incremental runs of the same table at once are harmless: both merge the same changes. What you want to avoid is an incremental run overlapping a full reload. To prevent that, put the replication's ops in a pool with a limit, as described in [Concurrency](../operations.md#concurrency).

## Monitoring

Alert on run failures and freshness as for any stream (see [Monitoring](../operations.md#monitoring)). For Change Tracking streams, also watch for the pipeline falling behind: `change_tracking_version` well below the source's `CHANGE_TRACKING_CURRENT_VERSION()` (see [Checking what a table last synced](#checking-what-a-table-last-synced)).

## Troubleshooting

Find the error message, then follow it to the fix. The sections below explain each one.

```mermaid
flowchart TD
    fail(["A table's run failed"]) --> msg{"What does<br/>the error say?"}
    msg -- "Change Tracking is not enabled" --> url{"Database in<br/>?database= ?"}
    url -- no --> fixurl["Move the database<br/>into ?database="]
    url -- yes --> on{"Table listed in<br/>sys.change_tracking_tables?"}
    on -- no --> enable["DBA: ALTER TABLE …<br/>ENABLE CHANGE_TRACKING"]
    on -- yes --> grant["DBA: GRANT VIEW<br/>CHANGE TRACKING"]
    msg -- "older than the oldest<br/>retained version" --> reload["Run a full reload"]
    msg -- "newer than the source's<br/>current version" --> reload
    msg -- "Invalid column name" --> cols["Fix select / primary_key<br/>in replication.yaml, deploy"]
    msg -- "… not in the table.<br/>Available columns: …" --> cols
    msg -- "no columns found" --> grant
    msg -- "SELECT permission<br/>was denied" --> sel["DBA: GRANT SELECT"]
    msg -- "Could not download<br/>sling binary" --> bin["Install Sling,<br/>set SLING_BINARY"]
    fixurl & enable & grant & cols & sel & bin --> rerun(["Re-run. Nothing is lost:<br/>the version wasn't advanced"])
    reload --> resume(["Incremental runs resume"])
    classDef done fill:#e3f4e1,stroke:#2e7d32,color:#222
    class rerun,resume done
```

### `Change Tracking is not enabled on dbo.JOBS, or the Sling user lacks VIEW CHANGE TRACKING permission, or the connection URL points at the wrong database`

SQL Server returned no version for the table. Check these in order:

1. **The URL.** Is the database in `?database=`? A path like `:1433/Dispatch` is read as an instance name. To see where you actually land, run `SELECT DB_NAME()` through the same connection:

   ```python
   from sling import Connection
   print(Connection("MSSQL_DISPATCH").exec("select db_name() as db"))
   ```

2. **Change Tracking on the database and the table:**

   ```sql
   SELECT DB_NAME(database_id) AS db, retention_period, retention_period_units_desc
   FROM sys.change_tracking_databases;

   SELECT OBJECT_SCHEMA_NAME(object_id) + '.' + OBJECT_NAME(object_id) AS tracked_table
   FROM sys.change_tracking_tables;
   ```

3. **Permissions:** `GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];`

### `last synced CT version … is older than the oldest retained version …`

See [Retention exceeded](#retention-exceeded).

### `last synced CT version … is newer than the source's current version …`

See [Source restored or failed over](#source-restored-or-failed-over).

### `Invalid column name 'x'` from SQL Server

A column listed in `select` doesn't exist in the source, perhaps because it was renamed. Fix the stream in `replication.yaml`. No changes are lost, because the version wasn't advanced.

### `dbo.JOBS: select excludes columns ['x'] that are not in the table. Available columns: …`

The stream's `select` excludes a column the table doesn't have, perhaps because it was renamed or dropped. Names are matched case-insensitively, so it isn't a casing problem. Fix or remove the exclusion, using the column list in the message. No changes are lost.

### `dbo.JOBS: primary_key columns ['x'] are not in the table. Available columns: …`

A `primary_key` column doesn't exist in the source. This only shows up when the columns are read from the table; with an explicit `select` list, SQL Server reports it as "Invalid column name". Fix `primary_key`. If the key really changed, run a [full reload](#full-reload) afterwards.

### `dbo.JOBS: column 'x y' has characters other than letters, digits and underscores, which isn't supported`

The table has a column whose name can't be used. Leave it out with `select: ['-x y']`.

### `dbo.JOBS: no columns found in INFORMATION_SCHEMA.COLUMNS`

SQL Server returned no columns for the table. `INFORMATION_SCHEMA` only shows columns the login can see, so this usually means a missing `GRANT SELECT ON [dbo].[JOBS]`. It can also mean the connection points at the wrong database (see the URL check above).

### `The SELECT permission was denied on the object 'JOBS'`

`GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];` Change Tracking needs `SELECT` on the table as well as `VIEW CHANGE TRACKING`.

### The target table is missing after the first run

The source table was empty. Sling doesn't create a table for an empty stream. The run still succeeded and recorded its version, and the table appears with the first change. To create it straight away, set `SLING_ALLOW_EMPTY: true` in the replication's `env` (see [Configuration](../configuration.md#sling-options)), then run a full reload.

### The target only has a handful of rows

It was probably dropped, truncated or recreated, and the incremental runs since then only merged the new changes. See [Target table recreated](#target-table-recreated).

### `Could not download sling binary`

The server can't reach GitHub to download Sling. Install the binary yourself and set `SLING_BINARY=/path/to/sling`.
