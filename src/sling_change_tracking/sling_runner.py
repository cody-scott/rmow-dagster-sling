"""Run one Sling replication for a planned load."""

import re

from sling import Replication

from .config import ChangeTrackedTable
from .planning import LoadPlan


def run_sling(spec: ChangeTrackedTable, plan: LoadPlan) -> str:
    """Run Sling and return its log output. Raises if Sling fails."""
    stream = {
        "mode": plan.mode,
        "object": spec.target_object,
        "primary_key": list(spec.primary_key),
        "sql": plan.sql,
    }
    if spec.target_options:
        stream["target_options"] = dict(spec.target_options)

    replication = Replication(
        source=spec.source_conn,
        target=spec.target_conn,
        env=dict(spec.sling_env),
        streams={spec.table: stream},
    )
    return replication.run(return_output=True) or ""


def parse_rows_loaded(sling_output: str) -> int:
    """Row count from Sling's log, or -1 if it can't be found."""
    match = re.search(r"inserted (\d+) rows", sling_output)
    return int(match.group(1)) if match else -1
