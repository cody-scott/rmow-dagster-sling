# Change Tracking

Change Tracking streams are an optional feature. A stream with `meta: {change_tracking: true}` is loaded from SQL Server [Change Tracking](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/about-change-tracking-sql-server): a full snapshot on the first run, then only the rows inserted, updated or deleted since the version the last run synced to. Each run merges on the primary key, and the last synced version is kept in the asset's materialization metadata.

Streams without the flag run as plain Sling streams, as described in [Configuration](../configuration.md).

- [When to use it](#when-to-use-it)
- [DBA setup](#dba-setup)
- [Marking a stream](#marking-a-stream)
- [Stream settings](#stream-settings)
- [Choosing columns](#choosing-columns)
- [Schema drift](#schema-drift)
- [Validation](#validation)
- [Command line](#command-line)

More on Change Tracking streams:

- [How it works](how-it-works.md): what each run does, and how every kind of source change appears in the target.
- [Using the data downstream](downstream.md): soft deletes, dbt sources and incremental models.
- [Operations](operations.md): full reloads, retention, restores, and troubleshooting by error message.

## When to use it

A plain Sling `incremental` stream with an `update_key` reads rows whose "last modified" value is newer than the last run's. That works when the table has a reliable modified column. Use a Change Tracking stream instead when:

- **There's no reliable modified column**, or some code paths update rows without setting it.
- **Rows arrive late with an old date.** A job entered a year late with a year-old business date is still picked up on the next run.
- **You need deletes.** Change Tracking reports deleted keys, and they land as soft deletes (`change_op = 'D'`). An `update_key` query can't see a row that's gone.

It needs a SQL Server source table with a primary key, and a DBA to turn Change Tracking on. Small lookup tables are usually simpler as plain `full-refresh` streams. See [Why not a "modified date" column?](how-it-works.md#why-not-a-modified-date-column) for more.

## DBA setup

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

The table must have a primary key. Change Tracking can't be enabled without one. To print these statements for every Change Tracking stream in a `defs.yaml`, use [`dba-setup`](#command-line).

On retention, see [Choosing a schedule and retention](operations.md#choosing-a-schedule-and-retention).

## Marking a stream

Add `meta.change_tracking: true` and a `primary_key`:

```yaml
# defs/dispatch/replication.yaml
source: MSSQL_DISPATCH
target: SNOWFLAKE_RAW
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
streams:
  dbo.JOBS:                             # Change Tracking, every column
    primary_key: [id, job_date]
    meta: {change_tracking: true}

  dbo.CASES:
    primary_key: case_id                # a string works for a single column
    select: [-notes, -attachment]       # every column except these
    meta:
      change_tracking: true
      dagster:
        description: Customer support cases.

  dbo.PAYMENTS:
    primary_key: payment_id
    select: [job_id, amount, paid_at]   # exactly these, plus the key
    meta: {change_tracking: true}

  dbo.STATUS_CODES:                     # plain Sling stream: a small lookup table
    mode: full-refresh
```

To make every stream in a file Change Tracking, put the flag in `defaults` and turn it off where you need a plain stream:

```yaml
defaults:
  object: raw_dispatch.{stream_schema}__{stream_table}
  meta: {change_tracking: true}
streams:
  dbo.JOBS:     {primary_key: [id, job_date]}
  dbo.CASES:    {primary_key: [case_id], select: [-notes]}
  dbo.STATUS_CODES:
    mode: full-refresh
    meta: {change_tracking: false}      # a stream's own value wins
```

The target table gets two extra columns, `change_op` (`I`, `U` or `D`) and `change_version`. See [What lands in the target](how-it-works.md#what-lands-in-the-target).

## Stream settings

| Stream setting | Change Tracking stream | Plain stream |
| --- | --- | --- |
| `meta.change_tracking` | `true`, on the stream or in `defaults.meta` | Missing or `false` |
| `primary_key` | Required (list or string). Sling merges on it, so it must match the real key in SQL Server. | As in Sling |
| `select` | Optional, as in Sling. See [Choosing columns](#choosing-columns). | As in Sling |
| `object` | The target table | As in Sling |
| `target_options`, `source_options` | Passed to Sling | As in Sling |
| `mode`, `sql`, `update_key` | Ignored: each run sets its own mode and SQL | As in Sling |
| stream name | One table, `schema.table`. Wildcards such as `dbo.*` are rejected. | Wildcards work as in dagster-sling |

Everything else (`meta.dagster` asset keys, groups, descriptions and deps, `translation`, the replication's `env`) works as for plain streams. Each Change Tracking asset also gets the `sqlserver` kind, so `dg.AssetSelection.tag("dagster/kind/sqlserver", "")` selects them all.

The source connection must set the SQL Server database. See [Connections](../configuration.md#connections).

## Choosing columns

`select` on a Change Tracking stream works as it does in Sling:

| `select` | Columns replicated | Columns read from SQL Server on each run |
| --- | --- | --- |
| missing, `*` or `["*"]` | every column | yes |
| `[-notes, -attachment]` | every column except these | yes |
| `[customer_id, status]` | exactly these, plus the primary key | no |

The primary key columns are always replicated, so you don't need to list them. Excluding one is an error.

When `select` doesn't list the columns, each run reads them from `INFORMATION_SCHEMA.COLUMNS`, in table order, just before it builds the SQL. Nothing is read when Dagster loads the definitions. Names are matched case-insensitively, and the source's casing is kept (`select: [-NOTES]` drops `Notes`). The primary key columns keep the casing you gave in `primary_key`.

You can't mix included and excluded columns (`[status, -notes]`). That fails when the definitions load. An excluded column that isn't in the table fails the run, and the error lists the table's columns.

## Schema drift

Which form of `select` you pick decides what happens when the source table changes:

- **`select` missing or exclusions only.** A new source column is picked up by the next run. Sling adds it to the target (its default `add_new_columns`), and rows loaded earlier hold null in it until they change or you [reload the table](operations.md#full-reload). A dropped source column stays in the target and is null in new rows. No run fails, and nobody has to step in.
- **An explicit list.** New source columns are left out until you add them to `select`. A listed column that's renamed or dropped fails the run with SQL Server's "Invalid column name" error. The version isn't advanced, so no changes are lost once you fix `select`.

Use an explicit list or exclusions to keep sensitive columns such as `ssn` out of the warehouse. With exclusions, a new sensitive column is replicated until you exclude it, so use an explicit list if that matters.

## Validation

Change Tracking streams are checked when Dagster loads the definitions, so mistakes show up before any run. Each error names the stream.

| Mistake | Error |
| --- | --- |
| no `primary_key` | `stream 'dbo.JOBS': Change Tracking streams need primary_key` |
| `select: [status, -notes]` | `stream 'dbo.JOBS': select can't mix included and excluded (-) columns; …` |
| `select: [-id]` where `id` is the key | `stream 'dbo.JOBS': dbo.JOBS: select excludes primary key columns ['id']; key columns are always replicated` |
| `dbo.*` as a Change Tracking stream | `stream 'dbo.*': Change Tracking streams can't use wildcards; list each table as its own stream` |
| stream name `JOBS` | `stream 'JOBS': table must be 'schema.table', got 'JOBS'` |
| `select: [opened at]` | `stream 'dbo.JOBS': Invalid column 'opened at': use letters, digits and underscores only.` |

Names must be plain identifiers: letters, digits and underscores, not starting with a digit. They're written into SQL, so anything else is rejected. A table or column whose name has spaces or other characters isn't supported. When the columns are read from the table, a run fails on such a column and tells you to leave it out with `select: ['-<name>']`.

Errors that need the table's columns, such as excluding a column that doesn't exist, show up when the run starts. See [Troubleshooting](operations.md#troubleshooting). A view doesn't help, because `CHANGETABLE` only works on base tables.

## Command line

`dba-setup` reads the component's `defs.yaml` and prints the [DBA setup](#dba-setup) statements for its Change Tracking streams. It connects to nothing; it only prints.

```bash
python -m rmow_dagster_sling dba-setup defs/dispatch/defs.yaml --user svc_sling --retention-days 14
```

```sql
-- Run once per database (skip if Change Tracking is already on).
-- Keep retention well above the longest outage you expect; see docs/change-tracking/operations.md.
-- ALTER DATABASE [<database>] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 14 DAYS, AUTO_CLEANUP = ON);

ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;
GRANT VIEW CHANGE TRACKING ON [dbo].[JOBS] TO [svc_sling];
GRANT SELECT ON [dbo].[JOBS] TO [svc_sling];
```

`--retention-days` defaults to 14. See the [API reference](../api.md#command-line).
