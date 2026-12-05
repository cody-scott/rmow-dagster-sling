"""Example Dagster definitions using sling-change-tracking.

Option A (below): tables listed in YAML.
Option B: tables built in Python with ct_table(...), shown at the bottom.
"""

from pathlib import Path

from sling_change_tracking import build_ct_definitions, load_ct_tables

defs = build_ct_definitions(
    load_ct_tables(Path(__file__).parent / "ct_tables.yaml"),
    cron_schedule="0 * * * *",   # hourly; must run well inside CT retention
    schedule_name="ct_tables_hourly",
)


# Option B: in Python
#
# from sling_change_tracking import ct_table, build_ct_definitions
#
# common = dict(
#     source_conn="MSSQL_SOURCE",
#     target_conn="SNOWFLAKE_RAW",
#     target_schema="raw_<source>",
#     asset_key_prefix=["snowflake", "<source>"],
#     group_name="<source>",
# )
# defs = build_ct_definitions(
#     [
#         ct_table("dbo.JOBS", ["id", "job_date"], ["col_a", "col_b", "col_c"], **common),
#         ct_table("dbo.CASES", ["case_id"], ["status", "opened_at"], **common),
#     ],
#     cron_schedule="0 * * * *",
# )
