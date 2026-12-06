# How it works

## A run, step by step

Each stream in the replication file is its own Dagster asset and op. Plain streams run through Sling as dagster-sling runs them. When a Change Tracking stream (`meta.change_tracking: true`) materializes:

1. **Read the versions.** SQL Server reports two numbers:
   - `CHANGE_TRACKING_CURRENT_VERSION()`: the latest committed change in the database.
   - `CHANGE_TRACKING_MIN_VALID_VERSION(table)`: the oldest version still kept for this table.
2. **Work out the columns.** If the stream's `select` doesn't list them, read them from `INFORMATION_SCHEMA.COLUMNS` (see [Which columns are read](#which-columns-are-read)).
3. **Find where the last run stopped.** The previous run's version is stored as `change_tracking_version` in the asset's latest materialization metadata. There's no state table to manage, and you can see the value in the Dagster UI.
4. **Decide what to load**: a snapshot, the changes since the last run, or a failure (see the flowchart below).
5. **Run Sling**, then record the version captured in step 1 as the new `change_tracking_version`.

If Sling fails, nothing is recorded. The version stays where it was, and the next run retries the same changes. Merging the same change twice gives the same result, so retries are safe.

```mermaid
flowchart LR
    start(["Asset<br/>materializes"]) --> versions["Read current and<br/>oldest kept version<br/>from SQL Server"]
    versions --> enabled{"Readable?"}
    enabled -- no --> failCT[["Fail: Change Tracking<br/>not enabled, no permission,<br/>or wrong database"]]
    enabled -- yes --> cols["Read the columns<br/>if select doesn't<br/>list them"]
    cols --> colsok{"select<br/>matches?"}
    colsok -- no --> failCols[["Fail: list the<br/>available columns"]]
    colsok -- yes --> first{"First run, or<br/>full_reload tag?"}
    first -- yes --> snap["<b>Snapshot</b><br/>full-refresh"]
    first -- no --> ret{"Last synced ≥<br/>oldest kept?"}
    ret -- no --> failRet[["Fail: retention<br/>exceeded,<br/>run a full reload"]]
    ret -- yes --> back{"Last synced ≤<br/>current?"}
    back -- no --> failBack[["Fail: source restored<br/>or failed over,<br/>run a full reload"]]
    back -- yes --> inc["<b>Changes</b> since<br/>last synced<br/>incremental merge"]
    snap --> sling{"Sling<br/>OK?"}
    inc --> sling
    sling -- yes --> record(["Record new<br/>version"])
    sling -- no --> keep(["Fail, version<br/>unchanged:<br/>next run retries"])
    classDef fail fill:#fde2e1,stroke:#c0392b,color:#222
    classDef ok fill:#e3f4e1,stroke:#2e7d32,color:#222
    class failCT,failCols,failRet,failBack,keep fail
    class record ok
```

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

## One incremental run, end to end

What a run sends to each system. Here the table last synced to version 120, and three changes have been committed since:

```mermaid
sequenceDiagram
    autonumber
    participant D as Dagster asset
    participant S as SQL Server
    participant L as Sling
    participant T as Snowflake
    D->>S: CHANGE_TRACKING_CURRENT_VERSION()<br/>CHANGE_TRACKING_MIN_VALID_VERSION(dbo.JOBS)
    S-->>D: current = 123, oldest kept = 50
    D->>S: INFORMATION_SCHEMA.COLUMNS for dbo.JOBS<br/>(only if select doesn't list the columns)
    S-->>D: id, job_date, customer_id, status, amount
    Note over D: last synced = 120 (latest materialization)<br/>120 ≥ 50, so load changes 121..123
    D->>L: run stream: mode incremental,<br/>primary key [id, job_date], changes SQL
    L->>S: select … from CHANGETABLE(CHANGES dbo.JOBS, 120)<br/>left join dbo.JOBS … where version ≤ 123
    S-->>L: 3 changed rows (I, U, D)
    L->>T: merge into raw_dispatch.dbo__jobs on primary key
    L-->>D: stream finished
    Note over D: materialization metadata:<br/>change_tracking_version = 123
```

## Which columns are read

When `select` lists the columns, the SQL uses exactly those, and SQL Server isn't asked for anything else.

When `select` is missing, `*`, or only exclusions (`[-notes]`), each run asks SQL Server for the table's columns, right after it reads the versions:

```sql
select COLUMN_NAME from INFORMATION_SCHEMA.COLUMNS
where TABLE_SCHEMA = 'dbo' and TABLE_NAME = 'JOBS'
order by ORDINAL_POSITION
```

Then it:

1. checks every `primary_key` column and every excluded column is in the list, matching names case-insensitively, and fails with the full list if one isn't;
2. puts the primary key columns first, in `primary_key`'s casing;
3. adds the rest in table order, in the table's casing, leaving out the excluded ones.

The resolved list is logged at debug level, along with the SQL. It's read on every run and never stored, so a column added to or dropped from the source simply shows up, or stops showing up, in the next run's SQL. Sling adds new columns to the target. Dropped ones stay there and are null in new rows. See [Schema drift](configuration.md#schema-drift).

Dagster never queries SQL Server when it loads the definitions, so a code location still loads when SQL Server is down.

## What lands in the target

The target table holds the primary key columns, the other replicated columns (every column, all but the excluded ones, or those listed in `select`), and these extra columns:

| Column | Type | Meaning |
| --- | --- | --- |
| `change_op` | `varchar(1)` | `I` insert, `U` update, `D` delete. Snapshot rows are `I`. |
| `change_version` | `bigint` | The Change Tracking version of the row's latest change. Snapshot rows get the version the snapshot started from. |
| `_sling_loaded_at` | timestamp | When Sling loaded the row. Only if the replication sets `env: {SLING_LOADED_AT_COLUMN: true}`. |

The target has **one row per primary key**. Incremental runs merge on the key: they update the existing row or insert a new one.

The table is the stream's `object`, as in any Sling replication. For example, `dbo.JOBS` with `defaults: {object: raw_dispatch.{stream_schema}__{stream_table}}` lands in `raw_dispatch.dbo__JOBS` (Snowflake upper-cases it).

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
| changes a column that isn't in `select` | `U`, with the listed columns unchanged | The row is touched, but no listed value changed |
| makes no changes | nothing | The run succeeds, writes nothing, and the version stays the same |

### A row's `change_op` over time

```mermaid
stateDiagram-v2
    direction LR
    state "I · inserted" as I
    state "U · updated" as U
    state "D · deleted (soft)" as D
    [*] --> I: snapshot or insert
    [*] --> D: insert + delete between runs
    I --> U: update
    U --> U: update
    I --> D: delete
    U --> D: delete
    D --> U: same key re-inserted
    U --> I: full reload
    D --> [*]: full reload removes it
```

A full reload rebuilds the table from a snapshot, so every live row becomes `I` again and soft-deleted rows disappear.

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
| The source is restored from a backup or failed over, so its version went backwards | The run fails with *"newer than the source's current version"* | Check the connection, then run with `change_tracking/full_reload=true`. See [Operations](operations.md#source-restored-or-failed-over). |
| Change Tracking isn't enabled on the table, or the user can't see it | The run fails with *"Change Tracking is not enabled on …"* | See [troubleshooting](operations.md#troubleshooting). |
| The target table is dropped or recreated | The next incremental run succeeds, but the table holds **only the new changes**. Nothing detects this. | Run with `change_tracking/full_reload=true`. |
| The source table is empty | The first run succeeds with 0 rows. Sling creates no target table yet. | Nothing. The table appears with the first change. |

## Why not a "modified date" column?

Incremental loads usually filter on a column like `modified_at > last_run`. That misses:

- rows written without updating `modified_at` (bulk loads, fixes run in SSMS, triggers that were turned off);
- deletes, because there's no row left to filter;
- rows inserted with an old date by processes that backfill.

Change Tracking is maintained by SQL Server itself, inside the same transaction as the change. None of those cases can slip past it.
