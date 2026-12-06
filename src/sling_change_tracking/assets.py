"""Dagster assets: one asset per Change Tracking table."""

from collections.abc import Sequence

import dagster as dg

from .config import ChangeTrackedTable
from .planning import FULL_RELOAD_TAG, LoadPlan, plan_load
from .sling_runner import parse_rows_loaded, run_sling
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


def change_tracking_asset(
    spec: ChangeTrackedTable,
    source: SqlServerChangeTracking | None = None,
) -> dg.AssetsDefinition:
    """Build one Dagster asset that replicates one Change Tracking table with Sling."""
    source = source or SqlServerChangeTracking()

    @dg.asset(
        key=spec.asset_key,
        group_name=spec.group_name,
        kinds={"sling", "sqlserver"},
        description=spec.description
        or f"Sling + Change Tracking replication of {spec.table} into {spec.target_object}.",
        pool=spec.pool,
        metadata={
            "change_tracking/source_table": spec.table,
            "change_tracking/target_object": spec.target_object,
            "change_tracking/primary_key": ", ".join(spec.primary_key),
        },
    )
    def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        plan, current_version, last_version = plan_for_run(context, spec, source)

        output = run_sling(spec, plan)  # raises if Sling fails, so the version is not advanced
        context.log.info(output[-4000:])

        return dg.MaterializeResult(
            metadata={
                **run_metadata(plan, current_version, last_version),
                "rows_loaded": parse_rows_loaded(output),
            }
        )

    return _asset


def change_tracking_assets(
    specs: Sequence[ChangeTrackedTable],
    source: SqlServerChangeTracking | None = None,
) -> list[dg.AssetsDefinition]:
    """One asset per table."""
    return [change_tracking_asset(spec, source) for spec in specs]


def build_definitions(
    specs: Sequence[ChangeTrackedTable],
    *,
    cron_schedule: str | None = None,
    schedule_name: str = "change_tracking_schedule",
    source: SqlServerChangeTracking | None = None,
) -> dg.Definitions:
    """Assets for every table, plus an optional schedule that runs them all.

    Each table is its own asset and step, so one table failing (e.g. retention
    exceeded) doesn't stop the others.
    """
    assets = change_tracking_assets(specs, source)
    schedules = []
    if cron_schedule:
        schedules.append(
            dg.ScheduleDefinition(name=schedule_name, target=assets, cron_schedule=cron_schedule)
        )
    return dg.Definitions(assets=assets, schedules=schedules)
