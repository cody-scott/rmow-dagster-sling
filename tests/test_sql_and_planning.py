import dagster as dg
import pytest

from rmow_dagster_sling import ChangeTrackedTable, ChangeTrackingVersions, SqlServerChangeTracking
from rmow_dagster_sling.planning import FULL_REFRESH, INCREMENTAL, plan_load
from rmow_dagster_sling.assets import resolve_columns
from rmow_dagster_sling.config import parse_select


def table(name, primary_key, columns):
    return ChangeTrackedTable(
        table=name, primary_key=primary_key, columns=columns, source_conn="SRC"
    )


SPEC = table("dbo.JOBS", ["id", "job_date"], ["col_a", "col_b"])
SOURCE = SqlServerChangeTracking()


def _normalise(sql: str) -> str:
    return " ".join(sql.split())


def test_snapshot_sql():
    sql = _normalise(SOURCE.snapshot_sql(SPEC, 120))
    assert sql == (
        "select t.[id], t.[job_date], t.[col_a], t.[col_b], "
        "cast('I' as varchar(1)) as change_op, cast(120 as bigint) as change_version "
        "from [dbo].[JOBS] as t"
    )


def test_changes_sql():
    sql = _normalise(SOURCE.changes_sql(SPEC, 100, 120))
    assert sql == (
        "select changes.[id], changes.[job_date], t.[col_a], t.[col_b], "
        "cast(changes.SYS_CHANGE_OPERATION as varchar(1)) as change_op, "
        "changes.SYS_CHANGE_VERSION as change_version "
        "from CHANGETABLE(CHANGES [dbo].[JOBS], 100) as changes "
        "left join [dbo].[JOBS] as t on t.[id] = changes.[id] and t.[job_date] = changes.[job_date] "
        "where changes.SYS_CHANGE_VERSION <= 120"
    )


def test_changes_sql_with_key_columns_only():
    spec = table("dbo.LINKS", ["a_id", "b_id"], [])
    sql = _normalise(SOURCE.changes_sql(spec, 1, 2))
    assert sql.startswith("select changes.[a_id], changes.[b_id], cast(changes.SYS_CHANGE_OPERATION")


def test_plan_first_run_is_a_snapshot():
    plan = plan_load(SPEC, ChangeTrackingVersions(current=120, min_valid=50), None, False, SOURCE)
    assert plan.mode == FULL_REFRESH
    assert "cast(120 as bigint)" in plan.sql


def test_plan_full_reload_tag_forces_a_snapshot():
    plan = plan_load(SPEC, ChangeTrackingVersions(current=120, min_valid=50), 100, True, SOURCE)
    assert plan.mode == FULL_REFRESH


def test_plan_within_retention_is_incremental():
    plan = plan_load(SPEC, ChangeTrackingVersions(current=120, min_valid=50), 100, False, SOURCE)
    assert plan.mode == INCREMENTAL
    assert "CHANGETABLE(CHANGES [dbo].[JOBS], 100)" in plan.sql


def test_plan_at_exactly_min_valid_is_still_incremental():
    plan = plan_load(SPEC, ChangeTrackingVersions(current=120, min_valid=100), 100, False, SOURCE)
    assert plan.mode == INCREMENTAL


def test_plan_past_retention_fails():
    with pytest.raises(dg.Failure, match="retention|oldest retained"):
        plan_load(SPEC, ChangeTrackingVersions(current=120, min_valid=101), 100, False, SOURCE)


def test_plan_fails_when_the_source_version_went_backwards():
    # e.g. the database was restored from a backup taken before the last sync
    with pytest.raises(dg.Failure, match="newer than the source's current version 90") as error:
        plan_load(SPEC, ChangeTrackingVersions(current=90, min_valid=50), 100, False, SOURCE)
    assert "change_tracking/full_reload=true" in str(error.value)


def test_plan_full_reload_recovers_from_a_source_version_that_went_backwards():
    plan = plan_load(SPEC, ChangeTrackingVersions(current=90, min_valid=50), 100, True, SOURCE)
    assert plan.mode == FULL_REFRESH


def test_plan_with_no_changes_since_the_last_run_is_incremental():
    plan = plan_load(SPEC, ChangeTrackingVersions(current=100, min_valid=50), 100, False, SOURCE)
    assert plan.mode == INCREMENTAL


@pytest.mark.parametrize(
    "name, pk, columns, message",
    [
        ("JOBS", ["id"], [], "schema.table"),
        ("dbo.JOBS;drop", ["id"], [], "table name"),
        ("dbo.JOBS", [], [], "at least one column"),
        ("dbo.JOBS", ["id"], ["bad col"], "column"),
    ],
)
def test_spec_rejects_bad_input(name, pk, columns, message):
    with pytest.raises(ValueError, match=message):
        table(name, pk, columns)


# ---------------------------------------------------------------- select: parsing and resolving


@pytest.mark.parametrize(
    "select, expected",
    [
        (None, (None, [])),
        ("*", (None, [])),
        (["*"], (None, [])),
        (["a", "b"], (["a", "b"], [])),
        ("a", (["a"], [])),
        (["-x", "-y"], (None, ["x", "y"])),
        (["- x"], (None, ["x"])),
    ],
)
def test_parse_select_forms(select, expected):
    assert parse_select(select, "stream 'dbo.JOBS'") == expected


@pytest.mark.parametrize(
    "select, message",
    [
        (["a", "-b"], "can't mix included and excluded"),
        (["*", "-b"], "can't mix '\\*'"),
        (["-"], "no column name"),
        ([1, 2], "list of column names"),
        ({"a": 1}, "list of column names"),
    ],
)
def test_parse_select_rejects_bad_forms_and_names_the_stream(select, message):
    with pytest.raises(ValueError, match=message) as error:
        parse_select(select, "stream 'dbo.JOBS'")
    assert "stream 'dbo.JOBS'" in str(error.value)


def unresolved(exclude=()):
    return ChangeTrackedTable(
        table="dbo.JOBS", primary_key=["id", "job_date"], columns=None, exclude=exclude,
        source_conn="SRC",
    )


AVAILABLE = ["ID", "Col_A", "job_date", "Col_B", "Notes"]


def test_resolve_all_keeps_table_order_and_casing_and_puts_keys_first():
    spec = unresolved().resolve(AVAILABLE)
    assert spec.is_resolved
    assert spec.primary_key == ("id", "job_date")
    assert spec.columns == ("Col_A", "Col_B", "Notes")


def test_resolve_exclude_matches_case_insensitively():
    spec = unresolved(exclude=["notes", "COL_A"]).resolve(AVAILABLE)
    assert spec.columns == ("Col_B",)
    assert spec.exclude == ()


def test_resolve_unknown_excluded_column_lists_the_available_columns():
    with pytest.raises(ValueError, match="excludes columns \\['nope'\\]") as error:
        unresolved(exclude=["nope"]).resolve(AVAILABLE)
    assert "Available columns: ID, Col_A, job_date, Col_B, Notes" in str(error.value)


def test_resolve_missing_key_column_lists_the_available_columns():
    with pytest.raises(ValueError, match="primary_key columns \\['job_date'\\]") as error:
        unresolved().resolve(["id", "col_a"])
    assert "Available columns: id, col_a" in str(error.value)


def test_resolve_column_with_unsupported_characters_says_how_to_leave_it_out():
    with pytest.raises(ValueError, match="select: \\['-bad col'\\]"):
        unresolved().resolve(["id", "job_date", "bad col"])
    assert unresolved(exclude=["bad col"]).resolve(["id", "job_date", "bad col", "ok"]).columns == ("ok",)


def test_excluding_a_key_column_is_rejected():
    with pytest.raises(ValueError, match="excludes primary key columns \\['ID'\\]"):
        unresolved(exclude=["ID"])


def test_sql_needs_resolved_columns():
    with pytest.raises(ValueError, match="columns aren't known yet"):
        SOURCE.snapshot_sql(unresolved(), 1)


class FakeColumns(SqlServerChangeTracking):
    def __init__(self, columns):
        self.columns = columns
        self.calls = 0

    def get_columns(self, spec):
        self.calls += 1
        return self.columns


def test_resolve_columns_reads_the_table_only_when_select_does_not_list_them():
    source = FakeColumns(AVAILABLE)
    assert resolve_columns(SPEC, source) is SPEC and source.calls == 0
    assert resolve_columns(unresolved(), source).columns == ("Col_A", "Col_B", "Notes")
    assert source.calls == 1


def test_resolve_columns_failures_say_what_to_do():
    with pytest.raises(dg.Failure, match="no columns found.*SELECT"):
        resolve_columns(unresolved(), FakeColumns([]))
    with pytest.raises(dg.Failure, match="Available columns.*Fix the stream's select"):
        resolve_columns(unresolved(exclude=["nope"]), FakeColumns(AVAILABLE))


def test_source_queries_turn_off_slings_default_row_cap(monkeypatch):
    """Without limit=0, Sling wraps queries in `select top 100 * from (...)`."""
    calls = []

    class FakeConnection:
        def __init__(self, name):
            self.name = name

        def exec(self, sql, limit=None):
            calls.append(limit)
            if "CHANGE_TRACKING_CURRENT_VERSION" in sql:
                return [{"CURRENT_VERSION": 5, "MIN_VALID_VERSION": 1}]
            return [{"COLUMN_NAME": f"c{i}"} for i in range(150)]

    monkeypatch.setattr("rmow_dagster_sling.source.Connection", FakeConnection)

    assert SOURCE.get_versions(SPEC) == ChangeTrackingVersions(5, 1)
    assert SOURCE.get_columns(SPEC) == [f"c{i}" for i in range(150)]
    assert calls == [0, 0]
