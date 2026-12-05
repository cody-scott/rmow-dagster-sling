import dagster as dg
import pytest

from sling_change_tracking import (
    FULL_REFRESH,
    INCREMENTAL,
    ChangeTrackingVersions,
    SqlServerChangeTracking,
    change_tracked_table,
    plan_load,
)

SPEC = change_tracked_table(
    "dbo.JOBS", ["id", "job_date"], ["col_a", "col_b"],
    source_conn="SRC", target_conn="TGT", target_schema="raw",
)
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
    spec = change_tracked_table("dbo.LINKS", ["a_id", "b_id"], [], source_conn="S", target_conn="T", target_schema="raw")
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
