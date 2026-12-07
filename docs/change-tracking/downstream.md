# Using the data downstream

The raw tables hold one row per primary key, plus `change_op` and `change_version`. This page shows how to query them, and how to build dbt models that don't miss late or deleted rows.

The examples also use `_sling_loaded_at`, the time Sling loaded each row. Incremental models need it (see [below](#incremental-models-filter-on-_sling_loaded_at)). Turn it on in the replication file:

```yaml
# replication.yaml
env:
  SLING_LOADED_AT_COLUMN: true
```

## Querying the raw table

```sql
-- the current state of the source table
select id, job_date, customer_id, status, amount
from raw_dispatch.dbo__jobs
where change_op <> 'D';

-- rows deleted in the source
select id, job_date, _sling_loaded_at as deletion_loaded_at
from raw_dispatch.dbo__jobs
where change_op = 'D';

-- what arrived in the last day, whatever its business date
select *
from raw_dispatch.dbo__jobs
where _sling_loaded_at >= dateadd(day, -1, current_timestamp());

-- late arrivals: loaded recently, but dated long ago
select id, job_date, _sling_loaded_at
from raw_dispatch.dbo__jobs
where _sling_loaded_at >= dateadd(day, -1, current_timestamp())
  and job_date < dateadd(month, -1, current_date());
```

Each row's `change_version` only goes up, so it shows the order in which changes happened in SQL Server. The numbers count changes across the whole database and aren't timestamps, so the gaps between them mean nothing.

## dbt sources

Point the dbt source at the raw schema, and give each table the same asset key the replication asset uses. Dagster then links the two in the asset graph, so the dbt models run after the data lands.

```yaml
# models/staging/dispatch/_sources.yml
version: 2

sources:
  - name: dispatch
    database: raw
    schema: raw_dispatch
    tables:
      - name: dbo__jobs
        meta:
          dagster:
            asset_key: ["target", "dbo", "jobs"]                  # matches the replication asset
        columns:
          - name: change_op
            tests:
              - accepted_values:
                  values: ["I", "U", "D"]
      - name: dbo__cases
        meta:
          dagster:
            asset_key: ["target", "dbo", "cases"]
```

The replication asset's key is the one dagster-sling gives the stream (see [Configuration](../configuration.md#asset-keys-and-names)), unless you set `meta.dagster.asset_key`. Run `dg list defs` to print every asset key. If you use dagster-dbt's component, you can instead set the keys in its `translation`.

## A staging model that drops deletes

```sql
-- models/staging/dispatch/stg_dispatch__jobs.sql
select
    id          as job_id,
    job_date,
    customer_id,
    status,
    amount,
    _sling_loaded_at
from {{ source('dispatch', 'dbo__jobs') }}
where change_op <> 'D'
```

A view or table built like this always matches the source's current state.

## Incremental models: filter on `_sling_loaded_at`

This is the most important rule downstream. **Incremental models must pick new rows by `_sling_loaded_at`, not by a business date.**

```sql
-- ❌ misses late rows: a job dated last year, loaded today, is older than max(job_date)
{% if is_incremental() %}
where job_date > (select max(job_date) from {{ this }})
{% endif %}
```

```sql
-- ✅ catches everything loaded since the last dbt run, whatever its date
{{ config(materialized='incremental', unique_key=['job_id', 'job_date']) }}

select
    id          as job_id,
    job_date,
    customer_id,
    status,
    amount,
    change_op,
    _sling_loaded_at
from {{ source('dispatch', 'dbo__jobs') }}
{% if is_incremental() %}
where _sling_loaded_at > (select max(_sling_loaded_at) from {{ this }})
{% endif %}
```

### Carrying deletes through an incremental model

If the incremental model filters out `change_op = 'D'`, a row deleted at the source stays in the model forever, because nothing arrives to replace it. Two options:

**Option 1: keep the flag, and filter in the layers above.**

```sql
{{ config(materialized='incremental', unique_key=['job_id', 'job_date']) }}

select
    id as job_id, job_date, customer_id, status, amount,
    change_op = 'D' as is_deleted,
    _sling_loaded_at
from {{ source('dispatch', 'dbo__jobs') }}
{% if is_incremental() %}
where _sling_loaded_at > (select max(_sling_loaded_at) from {{ this }})
{% endif %}
```

```sql
-- marts read only live rows
select * from {{ ref('int_dispatch__jobs') }} where not is_deleted
```

**Option 2: delete them with a post-hook.**

```sql
{{ config(
    materialized='incremental',
    unique_key=['job_id', 'job_date'],
    post_hook="delete from {{ this }} where is_deleted"
) }}

-- same select as Option 1, including is_deleted
```

Option 1 keeps a record of what was deleted. Option 2 keeps the model small.

## After a full reload

A full reload rebuilds the raw table: the soft-deleted rows disappear, and every row gets a new `_sling_loaded_at`. That means:

- **Incremental models re-merge every row.** The `unique_key` makes this correct, though it costs more than a normal run.
- **Rows that were soft-deleted are gone from raw.** An incremental model that kept them with `is_deleted = true` still has them. To clear them, run that model with `--full-refresh` after the reload:

  ```bash
  dbt build --select stg_dispatch__jobs+ --full-refresh
  ```

## Snapshots and history

The raw table keeps only the latest state of each key. For a history of how rows changed, put a dbt snapshot on top of the staging model:

```sql
-- snapshots/jobs_history.sql
{% snapshot jobs_history %}
{{ config(
    unique_key="job_id || '-' || job_date",
    strategy='check',
    check_cols=['status', 'amount', 'customer_id'],
    invalidate_hard_deletes=True
) }}
select * from {{ ref('stg_dispatch__jobs') }}
{% endsnapshot %}
```

A snapshot captures the state each time it runs. If a row changes twice between snapshot runs, you see only the second change. Change Tracking reports net changes too, so neither layer keeps every intermediate value.
