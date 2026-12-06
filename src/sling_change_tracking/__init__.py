"""Replicate SQL Server Change Tracking tables to Snowflake with Sling, as Dagster assets.

How a run works, per table:

    1. Ask SQL Server for the current CT version and the oldest version it still keeps.
    2. Look up the version the previous run synced to (stored on the asset's
       latest materialization as `change_tracking_version`).
    3. Decide what to load:
         - first run, or run tagged change_tracking/full_reload=true  -> full snapshot   (Sling full-refresh)
         - previous version still within CT retention   -> changes since it (Sling incremental merge)
         - previous version older than CT retention     -> fail; a full reload is needed
    4. Run Sling and record the new version on the materialization.

Typical use:

    from sling_change_tracking import build_definitions, load_tables

    defs = build_definitions(load_tables("tables.yaml"), cron_schedule="0 * * * *")

Or as a drop-in replacement for dagster_sling.SlingReplicationCollectionComponent, with
`meta: {change_tracking: true}` on the Change Tracking streams of the replication.yaml:

    type: sling_change_tracking.ChangeTrackingComponent
    attributes: {connections: ..., replications: [{path: replication.yaml}]}
"""

from .assets import (
    VERSION_KEY,
    build_definitions,
    change_tracking_asset,
    change_tracking_assets,
    get_last_synced_version,
)
from .component import ChangeTrackingComponent
from .config import ChangeTrackedTable, change_tracked_table, load_tables, tables_from_config
from .planning import FULL_REFRESH, FULL_RELOAD_TAG, INCREMENTAL, LoadPlan, plan_load
from .source import CHANGE_OP_COLUMN, CHANGE_VERSION_COLUMN, ChangeTrackingVersions, SqlServerChangeTracking

__all__ = [
    "CHANGE_OP_COLUMN",
    "CHANGE_VERSION_COLUMN",
    "FULL_REFRESH",
    "FULL_RELOAD_TAG",
    "INCREMENTAL",
    "VERSION_KEY",
    "ChangeTrackedTable",
    "ChangeTrackingComponent",
    "ChangeTrackingVersions",
    "LoadPlan",
    "SqlServerChangeTracking",
    "build_definitions",
    "change_tracking_asset",
    "change_tracking_assets",
    "change_tracked_table",
    "get_last_synced_version",
    "load_tables",
    "plan_load",
    "tables_from_config",
]
