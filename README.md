# sling-change-tracking

Replicate SQL Server **Change Tracking** (CT) tables to Snowflake with [Sling](https://slingdata.io), as [Dagster](https://dagster.io) assets. One asset per table.

Use it for tables that have a primary key but no reliable "modified" column. Change Tracking records every insert, update and delete, so rows that arrive late (even a year late, with an old business date) are picked up on the next run.

## How a run works

For each table:

1. Ask SQL Server for the current CT version and the oldest version it still keeps.
2. Look up the version the previous run synced to. It's stored on the asset's latest materialization as `change_tracking_version`, so you can see it in the Dagster UI.
3. Decide what to load:

   | Situation | Load | Sling mode |
   | --- | --- | --- |
   | First run, or run tagged `change_tracking/full_reload=true` | Whole table | `full-refresh` |
   | Previous version still within CT retention | Changes since that version | `incremental` (merge on primary key) |
   | Previous version older than CT retention | Nothing: the run fails, asking for a full reload | — |

4. Run Sling, then record the new version. If Sling fails, the version isn't advanced, so the next run retries the same changes. Re-merging changes does no harm.

Each run reads changes only up to the version it captured at the start. Anything committed later is picked up by the next run.

## What lands in the target

The source columns you list, plus:

| Column | Meaning |
| --- | --- |
| `change_op` | `I` insert, `U` update, `D` delete. Snapshot rows are `I`. |
| `change_version` | CT version of the change. Snapshot rows get the version the snapshot started from. |
| `_sling_loaded_at` | When Sling loaded the row. On by default, controlled by `sling_env`. |

**Deletes are soft.** A deleted source row stays in the target with `change_op = 'D'`, its key, and null data columns (Change Tracking doesn't keep the deleted values). Filter it out downstream, e.g. `where change_op <> 'D'` in a dbt prep model.

Downstream incremental models should filter on `_sling_loaded_at`, not on a business date. Otherwise late rows get past the raw layer but are skipped downstream.

## Setup

### 1. SQL Server (a DBA runs this)

```sql
ALTER DATABASE [YourDb] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 14 DAYS, AUTO_CLEANUP = ON);
ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;
GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];
GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];
```

To generate these statements for every table in your config:

```bash
python -m sling_change_tracking dba-setup tables.yaml --user svc_sling
```

Schedule runs well inside the retention period. If runs stop for longer than that, the next run fails and asks for a full reload.

### 2. Connections

Sling connections are environment variables named after the connection, holding a URL:

```text
MSSQL_SOURCE=sqlserver://svc_sling:<password>@<host>:1433?database=<database>
SNOWFLAKE_RAW=snowflake://<user>@<account>/<database>?warehouse=<wh>&role=<role>&private_key_path=<path>
```

For SQL Server, put the database in `?database=`, not in the path. A path segment is read as an instance name, so the connection silently uses the login's default database.

See Sling's connection docs for the options your authentication needs.

### 3. List the tables

`tables.yaml`:

```yaml
defaults:
  source_conn: MSSQL_SOURCE
  target_conn: SNOWFLAKE_RAW
  target_schema: raw_mysource              # target_object = {target_schema}.{schema}__{table}
  asset_key_prefix: [snowflake, mysource]  # asset_key     = prefix + [schema, table]
  group_name: mysource

tables:
  - table: dbo.JOBS
    primary_key: [id, job_date]
    columns: [col_a, col_b, col_c]         # non-key columns, listed explicitly

  - table: dbo.CASES
    primary_key: [case_id]
    columns: [status, opened_at]
    asset_key: [snowflake, mysource, dbo, cases]   # any derived value can be overridden
```

Per-table settings:

| Key | Required | Notes |
| --- | --- | --- |
| `table` | yes | `schema.table` |
| `primary_key` | yes | List of key columns. These are the merge keys. |
| `columns` | yes | Non-key columns to copy. Can be empty. Listing columns explicitly keeps new source columns from appearing without anyone noticing. |
| `source_conn`, `target_conn` | yes | Usually set in `defaults` |
| `target_schema` or `target_object` | one of them | `target_object` wins |
| `asset_key_prefix` or `asset_key` | no | `asset_key` wins |
| `group_name`, `description` | no | |
| `sling_env` | no | Default `{SLING_LOADED_AT_COLUMN: "true"}` |
| `target_options` | no | Passed to Sling's stream `target_options` |

Identifiers must be plain names (letters, digits, underscores). They're written into SQL, so anything else is rejected when the config loads.

### 4. Dagster

```python
from sling_change_tracking import build_definitions, load_tables

defs = build_definitions(
    load_tables("tables.yaml"),
    cron_schedule="0 * * * *",
    schedule_name="change_tracking_hourly",
)
```

You can also build the specs in Python with `change_tracked_table(...)`, or use `change_tracking_assets(specs)` and your own schedules and jobs. See `examples/`.

Each table is a separate asset, so one failing table doesn't stop the others.

### 5. Check the SQL before the first run

```bash
python -m sling_change_tracking preview tables.yaml --table dbo.JOBS --last-version 100 --current-version 120
```

This prints the snapshot SQL and the changes SQL exactly as Sling will run them. Run them in SSMS once to confirm the columns and permissions.

## Operations

| Task | How |
| --- | --- |
| See the synced version | Asset materialization metadata: `change_tracking_version`, `change_tracking_previous_version`, `change_tracking_mode`, `rows_loaded` |
| Full reload of a table | Launch its asset with run tag `change_tracking/full_reload=true` |
| Target table dropped or rebuilt | Same: run with `change_tracking/full_reload=true`. Without it, the next run only merges changes into the empty table. |
| Retention exceeded | The run fails with a message saying so. Run with `change_tracking/full_reload=true`. |
| Add a table | Enable CT on it (`dba-setup`), add it to the YAML, deploy |
| Stop runs overlapping a full reload | Each asset uses pool `change_tracking_{schema}_{table}`. Set a limit, e.g. `dagster instance concurrency set change_tracking_dbo_jobs 1`. Overlapping incremental runs are harmless without it. |

## Extending

`SqlServerChangeTracking` holds everything specific to SQL Server: `get_versions`, `snapshot_sql` and `changes_sql`. Subclass it and pass `source=` to `build_definitions` / `change_tracking_asset` to change the SQL or to fake the source. The end-to-end tests do this with SQLite.

## Development

```bash
pip install -e ".[test]"
pytest
```

The end-to-end tests run the real Sling binary and Dagster against SQLite. Only the SQL Server-specific SQL is faked.

`tests/test_smoke_sqlserver_postgres.py` runs the whole thing with nothing faked: SQL Server with Change Tracking, replicated into Postgres. It covers:

- **Every run path:** first-run snapshot, incremental merge, a run with no changes, the full-reload tag, retention exceeded (only that table fails, and a full reload recovers), a Sling failure (the version isn't advanced and the next run retries), a table without Change Tracking, and a connection to the wrong database.
- **What Change Tracking reports for each kind of change:** changes committed mid-run (left for the next run), a change committed during a snapshot (re-merged without duplicates), several updates to one row, insert then update, insert then delete (leaves a tombstone), delete then re-insert, a primary-key update (delete of the old key plus insert of the new one), and a dropped target table.
- **Table shapes and options:** key-only tables, an explicit `target_object`, the `_sling_loaded_at` column turned off, columns left out of the config, and data types (decimal, nvarchar Unicode, bit, datetime2, date, bigint, null). It's skipped unless `SMOKE_MSSQL_HOST` is set. CI runs it on every push and pull request with service containers (`.github/workflows/ci.yml`). To run it locally:

```bash
docker run -d --name smoke-mssql -e ACCEPT_EULA=Y -e 'MSSQL_SA_PASSWORD=Smoke_Test_Pw1!' \
    -p 14333:1433 mcr.microsoft.com/mssql/server:2022-latest
docker run -d --name smoke-pg -e POSTGRES_PASSWORD=smoke -p 15432:5432 postgres:16-alpine

pip install -e ".[test,smoke]"
SMOKE_MSSQL_HOST=localhost SMOKE_MSSQL_PORT=14333 SMOKE_PG_PORT=15432 \
    pytest tests/test_smoke_sqlserver_postgres.py -v
```
