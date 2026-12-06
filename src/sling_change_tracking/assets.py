"""Per-run helpers for Change Tracking assets: read the last synced version, plan the load, record it."""

import dagster as dg

from .config import ChangeTrackedTable
from .planning import FULL_RELOAD_TAG, LoadPlan, plan_load
from .source import SqlServerChangeTracking

VERSION_KEY = "change_tracking_version"


def get_last_synced_version(context: dg.AssetExecutionContext) -> int | None:
    """The CT version the last successful run synced to, from its materialization metadata."""
    entry = context.instance.get_latest_materialization_event(context.asset_key)
    if entry is None or entry.asset_materialization is None:
        return None
    value = entry.asset_materialization.metadata.get(VERSION_KEY)
    return int(value.value) if value is not None else None


def plan_for_run(
    context: dg.AssetExecutionContext,
    spec: ChangeTrackedTable,
    source: SqlServerChangeTracking,
) -> tuple[LoadPlan, int, int | None]:
    """Decide what this run loads: (plan, version syncing to, version last synced to).

    Needs the source connection to be resolvable, since it asks SQL Server for versions.
    """
    versions = source.get_versions(spec)
    last_version = get_last_synced_version(context)
    full_reload = context.run.tags.get(FULL_RELOAD_TAG, "").lower() == "true"

    plan = plan_load(spec, versions, last_version, full_reload, source)
    context.log.info(
        f"{spec.table}: mode={plan.mode}, last_version={last_version}, "
        f"syncing to version {versions.current}"
    )
    context.log.debug(plan.sql)
    return plan, versions.current, last_version


def run_metadata(plan: LoadPlan, current_version: int, last_version: int | None) -> dict:
    """Materialization metadata that records where this run synced to."""
    return {
        VERSION_KEY: current_version,
        "change_tracking_mode": plan.mode,
        "change_tracking_previous_version": last_version if last_version is not None else -1,
    }
