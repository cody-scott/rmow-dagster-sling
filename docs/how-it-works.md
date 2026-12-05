# How it works

## A run, step by step

Each table is a Dagster asset. When it materializes:

1. **Read the versions.** SQL Server reports two numbers:
   - `CHANGE_TRACKING_CURRENT_VERSION()`: the latest committed change in the database.
   - `CHANGE_TRACKING_MIN_VALID_VERSION(table)`: the oldest version still kept for this table.
2. **Find where the last run stopped.** The previous run's version is stored as `change_tracking_version` in the asset's latest materialization metadata. There's no state table to manage, and you can see the value in the Dagster UI.
3. **Decide what to load:**

   ```text
   no previous version, or run tag change_tracking/full_reload=true
       └─► snapshot the whole table                       Sling mode: full-refresh

   previous version >= oldest kept version
       └─► changes after previous, up to current          Sling mode: incremental (merge on primary key)

   previous version <  oldest kept version
       └─► fail: changes may have been cleaned up; a full reload is needed
   ```

4. **Run Sling**, then record the version captured in step 1 as the new `change_tracking_version`.

If Sling fails, nothing is recorded. The version stays where it was, and the next run retries the same changes. Merging the same change twice gives the same result, so retries are safe.

## Versions in a timeline

```text
version:   100        110        120        123             130
           │          │          │          │               │
run 1 ─────┼──────────┼──────────●          │               │   snapshot as of 120
           │          │          │          │               │
run 2      │          │          ├──────────●               │   changes 121..123
           │          │          │          │               │
run 3      │          │          │          ├───────────────●   changes 124..130
```

Each run reads changes **up to the version it captured at the start**. Anything committed while the run is in progress is newer than that version, so the next run picks it up. Nothing falls through the gap.

A snapshot reads the table as it is when the query runs. That can include a few changes committed just after the version was captured. Those changes are still newer than the recorded version, so the next run merges them again, which is harmless. The smoke tests check both of these cases.

## What lands in the target

The target table holds the primary key columns, the `columns` you listed, and these extra columns:

| Column | Type | Meaning |
| --- | --- | --- |
| `change_op` | `varchar(1)` | `I` insert, `U` update, `D` delete. Snapshot rows are `I`. |
| `change_version` | `bigint` | The Change Tracking version of the row's latest change. Snapshot rows get the version the snapshot started from. |
| `_sling_loaded_at` | timestamp | When Sling loaded the row. On by default; turn it off with `sling_env: {}`. |

The target has **one row per primary key**. Incremental runs merge on the key: they update the existing row or insert a new one.

The default table name is `{target_schema}.{schema}__{table}`, in lowercase. For example, `dbo.JOBS` with `target_schema: raw_dispatch` becomes `raw_dispatch.dbo__jobs`.

## How each kind of change appears

Change Tracking records the *net* change to each row since a version, not every individual statement. The data columns are read from the live table when the run happens. So the target shows each row's latest state, plus the net operation since the last run.

Every case below runs against a real SQL Server in the [smoke tests](development.md#smoke-tests).

| Between two runs, the source… | The target row ends up as | Notes |
| --- | --- | --- |
| inserts a row | `I`, with its values | |
| updates a row | `U`, with the new values | |
| updates a row several times | `U`, with the **last** values | One row, not one per update |
| inserts, then updates a row | `I`, with the updated values | Net effect is an insert |
| deletes a row | `D`, key kept, data columns null | A soft delete. See below. |
| inserts, then deletes a row | `D`, key kept, data columns null | A *tombstone* for a key the target never saw |
| deletes, then re-inserts the same key | `U`, with the new values | |
| changes a primary key value | `D` for the old key **and** `I` for the new key | Change Tracking treats it as delete + insert |
| inserts a row with an old business date | `I`, with its values | The reason to use Change Tracking at all |
| changes a column that isn't in `columns` | `U`, with the listed columns unchanged | The row is touched, but no listed value changed |
| makes no changes | nothing | The run succeeds, `rows_loaded = 0`, and the version stays the same |

### Soft deletes

Change Tracking keeps the keys of deleted rows, not their values. A deleted row therefore stays in the target with `change_op = 'D'`, its key, and nulls in every data column.

```sql
-- current rows only
select * from raw_dispatch.dbo__jobs where change_op <> 'D';

-- what was deleted, and roughly when
select id, job_date, _sling_loaded_at as deleted_seen_at
from raw_dispatch.dbo__jobs
where change_op = 'D';
```

A full reload rebuilds the table from the source, so it removes the soft-deleted rows.

## Failure behaviour

| What goes wrong | What happens | What to do |
| --- | --- | --- |
| Sling fails (network, permissions, a renamed column) | The run fails. The version isn't advanced. | Fix the cause, then re-run. The same changes are retried. |
| Runs stopped for longer than the retention period | That table's run fails with *"older than the oldest retained version"*. Other tables still load. | Run with `change_tracking/full_reload=true`. |
| Change Tracking isn't enabled on the table, or the user can't see it | The run fails with *"Change Tracking is not enabled on …"* | See [troubleshooting](operations.md#troubleshooting). |
| The target table is dropped | The next incremental run recreates it, but with **only the new changes** | Run with `change_tracking/full_reload=true`. |
| The source table is empty | The first run succeeds with 0 rows. Sling creates no target table yet. | Nothing. The table appears with the first change. |

## Why not a "modified date" column?

Incremental loads usually filter on a column like `modified_at > last_run`. That misses:

- rows written without updating `modified_at` (bulk loads, fixes run in SSMS, triggers that were turned off);
- deletes, because there's no row left to filter;
- rows inserted with an old date by processes that backfill.

Change Tracking is maintained by SQL Server itself, inside the same transaction as the change. None of those cases can slip past it.
