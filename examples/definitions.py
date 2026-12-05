"""Example Dagster definitions using sling-change-tracking.

Option A (below): tables listed in YAML.
Option B: tables built in Python with change_tracked_table(...), shown at the bottom.
"""

from pathlib import Path

from sling_change_tracking import build_definitions, load_tables

defs = build_definitions(
    load_tables(Path(__file__).parent / "tables.yaml"),
    cron_schedule="0 * * * *",   # hourly; must run well inside CT retention
    schedule_name="change_tracking_hourly",
)


# Option B: in Python
#
# from sling_change_tracking import change_tracked_table, build_definitions
#
# common = dict(
#     source_conn="MSSQL_SOURCE",
#     target_conn="SNOWFLAKE_RAW",
#     target_schema="raw_<source>",
#     asset_key_prefix=["snowflake", "<source>"],
#     group_name="<source>",
# )
# defs = build_definitions(
#     [
#         change_tracked_table("dbo.JOBS", ["id", "job_date"], ["col_a", "col_b", "col_c"], **common),
#         change_tracked_table("dbo.CASES", ["case_id"], ["status", "opened_at"], **common),
#     ],
#     cron_schedule="0 * * * *",
# )
