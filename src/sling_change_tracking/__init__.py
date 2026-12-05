"""Replicate SQL Server Change Tracking tables to Snowflake with Sling, as Dagster assets.

How a run works, per table:

    1. Ask SQL Server for the current CT version and the oldest version it still keeps.
    2. Look up the version the previous run synced to (stored on the asset's
       latest materialization as `ct_version`).
    3. Decide what to load:
         - first run, or run tagged ct/full_reload=true  -> full snapshot   (Sling full-refresh)
         - previous version still within CT retention   -> changes since it (Sling incremental merge)
         - previous version older than CT retention     -> fail; a full reload is needed
    4. Run Sling and record the new version on the materialization.

Typical use:

    from sling_change_tracking import build_ct_definitions, load_ct_tables

    defs = build_ct_definitions(load_ct_tables("ct_tables.yaml"), cron_schedule="0 * * * *")
"""

from .assets import (
    VERSION_KEY,
    build_ct_definitions,
    ct_sling_asset,
    ct_sling_assets,
    get_last_synced_version,
)
from .config import CtTable, ct_table, load_ct_tables
from .planning import FULL_REFRESH, FULL_RELOAD_TAG, INCREMENTAL, LoadPlan, plan_load
from .source import CHANGE_OP_COLUMN, CHANGE_VERSION_COLUMN, CtVersions, SqlServerChangeTracking

__all__ = [
    "CHANGE_OP_COLUMN",
    "CHANGE_VERSION_COLUMN",
    "FULL_REFRESH",
    "FULL_RELOAD_TAG",
    "INCREMENTAL",
    "VERSION_KEY",
    "CtTable",
    "CtVersions",
    "LoadPlan",
    "SqlServerChangeTracking",
    "build_ct_definitions",
    "ct_sling_asset",
    "ct_sling_assets",
    "ct_table",
    "get_last_synced_version",
    "load_ct_tables",
    "plan_load",
]
