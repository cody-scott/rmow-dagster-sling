"""Replicate SQL Server Change Tracking tables to Snowflake with Sling, as Dagster assets.

How a run works, per table:

    1. Ask SQL Server for the current CT version and the oldest version it still keeps.
    2. Look up the version the previous run synced to (stored on the asset's
       latest materialization as `change_tracking_version`).
    3. Decide what to load:
         - first run, or run tagged change_tracking/full_reload=true  -> full snapshot   (Sling full-refresh)
         - previous version still within CT retention   -> changes since it (Sling incremental merge)
         - previous version older than CT retention     -> fail; a full reload is needed
         - previous version newer than the source's     -> fail; a full reload is needed
    4. Run Sling and record the new version on the materialization.

Use it as a drop-in replacement for dagster_sling.SlingReplicationCollectionComponent, with
`meta: {change_tracking: true}` on the Change Tracking streams of the replication.yaml:

    # defs.yaml
    type: sling_change_tracking.ChangeTrackingComponent
    attributes: {connections: ..., replications: [{path: replication.yaml}]}

    # replication.yaml
    streams:
      dbo.JOBS:
        primary_key: [id]
        meta: {change_tracking: true}      # every column; or select: [a, b] / [-x, -y]

Every stream is its own op and asset. Streams without the flag run as plain Sling.
"""

from .assets import VERSION_KEY
from .component import ChangeTrackingComponent
from .config import ChangeTrackedTable
from .planning import FULL_RELOAD_TAG
from .source import CHANGE_OP_COLUMN, CHANGE_VERSION_COLUMN, ChangeTrackingVersions, SqlServerChangeTracking

# The component is the interface. SqlServerChangeTracking (with the ChangeTrackedTable and
# ChangeTrackingVersions types its methods take and return) is exported for subclassing.
__all__ = [
    "CHANGE_OP_COLUMN",
    "CHANGE_VERSION_COLUMN",
    "FULL_RELOAD_TAG",
    "VERSION_KEY",
    "ChangeTrackedTable",
    "ChangeTrackingComponent",
    "ChangeTrackingVersions",
    "SqlServerChangeTracking",
]
