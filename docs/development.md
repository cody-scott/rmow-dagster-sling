# Development

```bash
git clone https://github.com/cody-scott/rmow-dagster-sling.git
cd rmow-dagster-sling
uv run --extra test pytest
uv build                         # sdist and wheel into dist/ (uv_build backend)
```

## Test layout

| File | What it tests | Needs |
| --- | --- | --- |
| `tests/test_sql_and_planning.py` | The exact SQL generated, the snapshot/incremental/fail decision, and spec validation | Nothing |
| `tests/test_component.py` | The component through Dagster and the real Sling binary, with SQLite standing in for SQL Server: drop-in parity with dagster-sling, one op per stream, load-time validation, the run lifecycle, and the command line | Nothing (Sling downloads itself) |
| `tests/test_smoke_sqlserver_postgres.py` | Everything against a real SQL Server and Postgres, with nothing faked | Docker; skipped otherwise |

## Smoke tests

The smoke tests run every path against a real SQL Server with Change Tracking and a real Postgres target, so SQL Server's own behaviour is tested rather than assumed. Each test writes a `defs.yaml` and `replication.yaml` and loads `SlingReplicationCollectionComponent` from them, as a user would. Each test gets a fresh database, a fresh target schema and a fresh Dagster instance.

They cover:

- **Every run path:** first-run snapshot, incremental merge, a run with no changes, the full-reload tag (including its value being case-insensitive), retention exceeded (only that table fails, and a full reload recovers), a Sling failure (the version isn't advanced and the next run retries), a table without Change Tracking, and a connection to the wrong database.
- **What Change Tracking reports for each kind of change:** changes committed mid-run, a change committed during a snapshot, several updates to one row, insert then update, insert then delete, delete then re-insert, a primary-key update, a change to a column that isn't replicated, a dropped target table, and an empty source table.
- **Table shapes and options:** key-only tables, an explicit `object`, `column_casing: snake`, and a round trip of data types (decimal, nvarchar Unicode, bit, datetime2, date, bigint, null).
- **The shipped component type,** with connections given inline in `defs.yaml` and a plain stream beside a Change Tracking one.

### Running them locally

```bash
docker run -d --name smoke-mssql -e ACCEPT_EULA=Y -e 'MSSQL_SA_PASSWORD=Smoke_Test_Pw1!' \
    -p 14333:1433 mcr.microsoft.com/mssql/server:2022-latest
docker run -d --name smoke-pg -e POSTGRES_PASSWORD=smoke -p 15432:5432 postgres:16-alpine

SMOKE_MSSQL_HOST=localhost SMOKE_MSSQL_PORT=14333 SMOKE_PG_PORT=15432 \
    uv run --extra test --extra smoke pytest tests/test_smoke_sqlserver_postgres.py -v

# one test
SMOKE_MSSQL_HOST=localhost SMOKE_MSSQL_PORT=14333 SMOKE_PG_PORT=15432 \
    uv run --extra test --extra smoke pytest tests/test_smoke_sqlserver_postgres.py -k primary_key_update -v

docker rm -f smoke-mssql smoke-pg
```

SQL Server needs about 2 GB of memory. The tests wait up to 3 minutes for it to accept logins, so you can start them straight after `docker run`. On a small machine, add `-e MSSQL_MEMORY_LIMIT_MB=1400`.

| Variable | Default | |
| --- | --- | --- |
| `SMOKE_MSSQL_HOST` | none | Must be set; the tests are skipped if it isn't |
| `SMOKE_MSSQL_PORT` | `1433` | |
| `SMOKE_MSSQL_PASSWORD` | `Smoke_Test_Pw1!` | The `sa` password |
| `SMOKE_PG_HOST` | `localhost` | |
| `SMOKE_PG_PORT` | `5432` | |
| `SMOKE_PG_PASSWORD` | `smoke` | The `postgres` password |

### Writing a smoke test

The `smoke` fixture creates the source database and returns a harness. The `jobs` and `cases` fixtures add two ready-made tables. The harness uses the connections `SMOKE_MSSQL` and `SMOKE_PG` from environment variables, so a test can repoint one.

```python
def test_my_case(smoke, jobs):
    smoke.run()                                    # first run: snapshot
    mssql("update dbo.JOBS set col_a = 'x' where id = 1")
    smoke.run()                                    # asserts the run succeeded
    assert smoke.md("dbo.JOBS")["mode"] == "incremental"
    assert jobs()[0] == (1, "2026-12-01", "x", 10, "U")


def test_my_own_table(smoke):
    smoke.create_table("dbo.THINGS", "id int not null, name varchar(20)", ["id"], ["name"])
    mssql("insert dbo.THINGS values (1, 'a')")
    smoke.run()
    assert pg("select id, name, change_op from landing.dbo__things") == [(1, "a", "I")]
```

| Helper | Does |
| --- | --- |
| `mssql(sql)` | Runs SQL in the source database |
| `pg(sql)` | Runs SQL in Postgres and returns the rows |
| `target_columns(table)` | Column names of `landing.<table>` |
| `smoke.create_table(table, ddl, primary_key, columns, track=True, **stream_options)` | Creates a source table, enables Change Tracking, and adds a Change Tracking stream for it (`select` is the key plus `columns`; `stream_options` such as `object` or `target_options` go into the stream) |
| `smoke.run(tags=None, expect_success=True)` | Writes the defs files, loads the component, and materializes every stream. Use `expect_success=False` for a run you expect to fail, or `None` to skip the check. |
| `smoke.md(table)` | The latest metadata: `mode`, `version`, `previous`, `rows`. `None` if the table never materialized. |
| `smoke.failures(result)` | Every step failure message from a run, joined |
| `smoke.source = …` | Swaps in a `SqlServerChangeTracking` subclass for later runs (through the component's `build_source`) |

## CI

`.github/workflows/ci.yml` runs on every push to `main` and on every pull request:

| Job | Runs | Time |
| --- | --- | --- |
| `unit` | `pytest` (smoke tests skipped) | ~1 min |
| `smoke (SQL Server -> Postgres)` | The smoke tests, against SQL Server 2022 and Postgres 16 service containers | ~4 min |

`.gitlab-ci.yml` runs the same two jobs on GitLab, for merge requests, the default branch and tags. It uses the `ghcr.io/astral-sh/uv:python3.12-bookworm-slim` image, reaches the databases through the service aliases `mssql` and `postgres`, and caches uv downloads keyed on `uv.lock`. The smoke job needs a runner that can start service containers (the Docker or Kubernetes executor) with enough memory for SQL Server (about 2 GB).

After the tests pass, GitLab also builds and publishes:

| Job | Runs | When |
| --- | --- | --- |
| `build` | `uv build`; the sdist and wheel are kept as job artifacts for a week | Every pipeline |
| `publish` | `uv publish` to the project's GitLab PyPI registry, authenticated with `CI_JOB_TOKEN` | Tags only |

To release, bump the version (`uv version --bump patch`), commit, and push a matching tag (`v0.1.1` or `0.1.1`). The publish job fails if the tag doesn't match the version in `pyproject.toml`. To install from the registry:

```bash
uv add rmow-dagster-sling --index rmow=https://<gitlab-host>/api/v4/projects/<project-id>/packages/pypi/simple
```

To see GitHub results from the terminal:

```bash
gh run list --branch my-branch
gh run watch <run-id> --exit-status
gh run view --job <job-id> --log
```
