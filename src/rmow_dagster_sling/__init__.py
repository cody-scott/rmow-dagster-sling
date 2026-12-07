"""A drop-in dagster-sling component that runs every Sling stream as its own Dagster op and asset, with SQL Server Change Tracking support.

Use it as a drop-in replacement for dagster_sling.SlingReplicationCollectionComponent; only
the module prefix of `type:` changes. Every stream in the replication.yaml becomes its own
op and asset, so streams run in parallel and one failing doesn't stop the others:

    # defs.yaml
    type: rmow_dagster_sling.SlingReplicationCollectionComponent
    attributes: {connections: ..., replications: [{path: replication.yaml}]}

    # replication.yaml
    streams:
      dbo.CUSTOMERS:
        mode: full-refresh                 # a plain Sling stream, run as dagster-sling runs it
      dbo.JOBS:
        primary_key: [id]
        meta: {change_tracking: true}      # every column; or select: [a, b] / [-x, -y]

Streams with `meta: {change_tracking: true}` are loaded from SQL Server Change Tracking.
How a run works, per Change Tracking stream:

    1. Ask SQL Server for the current CT version and the oldest version it still keeps.
    2. Look up the version the previous run synced to (stored on the asset's
       latest materialization as `change_tracking_version`).
    3. Decide what to load:
         - first run, or run tagged change_tracking/full_reload=true  -> full snapshot   (Sling full-refresh)
         - previous version still within CT retention   -> changes since it (Sling incremental merge)
         - previous version older than CT retention     -> fail; a full reload is needed
         - previous version newer than the source's     -> fail; a full reload is needed
    4. Run Sling and record the new version on the materialization.
"""

from .assets import VERSION_KEY
from .component import SlingReplicationCollectionComponent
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
    "ChangeTrackingVersions",
    "SlingReplicationCollectionComponent",
    "SqlServerChangeTracking",
]
