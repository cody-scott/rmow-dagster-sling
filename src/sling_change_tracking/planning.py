"""Decide what a run loads: a full snapshot or the changes since the last run."""

from typing import NamedTuple

import dagster as dg

from .config import ChangeTrackedTable
from .source import ChangeTrackingVersions, SqlServerChangeTracking

FULL_RELOAD_TAG = "change_tracking/full_reload"

FULL_REFRESH = "full-refresh"
INCREMENTAL = "incremental"


class LoadPlan(NamedTuple):
    mode: str   # Sling mode: FULL_REFRESH or INCREMENTAL
    sql: str


def plan_load(
    spec: ChangeTrackedTable,
    versions: ChangeTrackingVersions,
    last_version: int | None,
    full_reload: bool,
    source: SqlServerChangeTracking,
) -> LoadPlan:
    """
    - first run, or a full reload was requested  -> snapshot the whole table
    - last version still within CT retention     -> changes since the last version
    - last version older than CT retention       -> fail: changes may have been lost
    - last version newer than the source's       -> fail: the source was restored, failed over
                                                    or repointed, so the target may hold rows
                                                    the source no longer has
    """
    if last_version is None or full_reload:
        return LoadPlan(FULL_REFRESH, source.snapshot_sql(spec, versions.current))

    if last_version < versions.min_valid:
        raise dg.Failure(
            f"{spec.table}: last synced CT version {last_version} is older than the oldest "
            f"retained version {versions.min_valid}, so changes may have been lost. "
            f"Re-run with tag {FULL_RELOAD_TAG}=true to reload the table."
        )

    if last_version > versions.current:
        raise dg.Failure(
            f"{spec.table}: last synced CT version {last_version} is newer than the source's "
            f"current version {versions.current}. The database was probably restored from a backup, "
            "failed over, or the connection points at another server, so the target may no longer "
            f"match the source. Re-run with tag {FULL_RELOAD_TAG}=true to reload the table."
        )

    return LoadPlan(INCREMENTAL, source.changes_sql(spec, last_version, versions.current))
