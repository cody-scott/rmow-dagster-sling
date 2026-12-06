"""A drop-in replacement for dagster_sling.SlingReplicationCollectionComponent, with Change Tracking.

The defs.yaml and replication.yaml are the same as dagster-sling's; only `type:` changes:

    # defs/dispatch/defs.yaml
    type: sling_change_tracking.ChangeTrackingComponent
    attributes:
      connections:
        MSSQL_DISPATCH:
          type: sqlserver
          host: sql01
          database: Dispatch
          user: svc_sling
          password: "{{ env.MSSQL_PASSWORD }}"
        SNOWFLAKE_RAW: {type: snowflake, ...}
      replications:
        - path: replication.yaml

    # defs/dispatch/replication.yaml (a normal Sling replication file)
    source: MSSQL_DISPATCH
    target: SNOWFLAKE_RAW
    defaults:
      object: raw_dispatch.{stream_schema}__{stream_table}
    streams:
      dbo.CUSTOMERS:                    # a plain Sling stream, run as usual
        mode: full-refresh
      dbo.JOBS:                         # a Change Tracking stream, every column
        primary_key: [id, job_date]
        meta:
          change_tracking: true
      dbo.CASES:                        # a Change Tracking stream, all but two columns
        primary_key: [case_id]
        select: [-notes, -attachment]
        meta:
          change_tracking: true

Two differences from dagster-sling:

- Every stream is its own op, so streams run in parallel and one failing doesn't stop
  the others. Op names are "{op.name or file stem}__{stream}".
- Streams with `meta.change_tracking: true` (in the stream or in `defaults`) are loaded
  from SQL Server Change Tracking: a full snapshot on the first run, then only the rows
  changed since the version the last run synced to. Their `mode` is set on each run.
"""

import re
from collections.abc import Iterator, Mapping
from copy import deepcopy
from pathlib import Path
from typing import Any

import dagster as dg
import yaml
from dagster.components.resolved.core_models import OpSpec
from dagster_shared.utils import environ
from dagster_sling import SlingReplicationCollectionComponent, SlingResource, sling_assets
from dagster_sling.asset_decorator import get_streams_from_replication, streams_with_default_dagster_meta
from dagster_sling.components.sling_replication_collection.component import (
    SlingComponentTranslator,
    SlingReplicationSpecModel,
)

from .assets import plan_for_run, run_metadata
from .config import ChangeTrackedTable, parse_select
from .source import SqlServerChangeTracking

CHANGE_TRACKING_META_KEY = "change_tracking"

# Stream settings that the generated SQL replaces.
_REPLACED_STREAM_KEYS = ("sql", "select", "mode", "update_key")


def _op_name(base: str, stream_name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", f"{base}__{stream_name}").lower()


def _expand_object(template: str, stream_name: str) -> str:
    """Fill in Sling's stream placeholders, for metadata and the command line (Sling does its own)."""
    schema, _, table = stream_name.partition(".")
    values = {"{stream_schema}": schema, "{stream_table}": table, "{stream_name}": stream_name}
    for placeholder, value in values.items():
        template = template.replace(placeholder, value)
    return template


def stream_settings(replication: Mapping[str, Any], stream_name: str) -> dict[str, Any]:
    """A stream's settings with the replication's `defaults` applied, as Sling would see them."""
    defaults = replication.get("defaults") or {}
    stream = (replication.get("streams") or {}).get(stream_name) or {}
    settings = {**defaults, **stream}
    settings["meta"] = {**(defaults.get("meta") or {}), **(stream.get("meta") or {})}
    return settings


def is_change_tracking_stream(replication: Mapping[str, Any], stream_name: str) -> bool:
    return bool(stream_settings(replication, stream_name)["meta"].get(CHANGE_TRACKING_META_KEY))


def change_tracking_spec(
    replication: Mapping[str, Any], stream_name: str, asset_key: dg.AssetKey
) -> ChangeTrackedTable:
    """The ChangeTrackedTable for a Change Tracking stream in a Sling replication."""
    settings = stream_settings(replication, stream_name)
    where = f"stream {stream_name!r}"
    if "*" in stream_name:
        raise ValueError(
            f"{where}: Change Tracking streams can't use wildcards; list each table as its own stream"
        )
    primary_key = settings.get("primary_key")
    if isinstance(primary_key, str):
        primary_key = [primary_key]
    if not primary_key:
        raise ValueError(f"{where}: Change Tracking streams need primary_key")
    try:
        columns, exclude = parse_select(settings.get("select"), where)
        if columns is not None:
            keys = {column.lower() for column in primary_key}
            columns = [column for column in columns if column.lower() not in keys]
        return ChangeTrackedTable(
            table=stream_name,
            primary_key=primary_key,
            columns=columns,
            exclude=exclude,
            source_conn=replication["source"],
            target_conn=replication["target"],
            target_object=_expand_object(settings.get("object") or stream_name, stream_name),
            asset_key=asset_key,
        )
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from error


class ChangeTrackingComponent(SlingReplicationCollectionComponent):
    """Sling replications as Dagster assets, one op per stream, with Change Tracking streams.

    Takes the same attributes as dagster_sling.SlingReplicationCollectionComponent:
    `connections`, and `replications` (each with `path`, `op`, `translation`,
    `include_metadata`). Mark a stream as Change Tracking with `meta.change_tracking: true`
    and give it `primary_key`. `select` is optional, as in Sling: missing or `*` for every
    column, `[a, b]` for just those, `[-x, -y]` for all but those.
    """

    def build_source(self) -> SqlServerChangeTracking:
        """The Change Tracking reader. Override to support another dialect or fake the source."""
        return SqlServerChangeTracking()

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        assets = []
        for replication_spec in self.replications:
            assets.extend(self.build_stream_assets(context, replication_spec))
        return dg.Definitions(assets=assets)

    def build_stream_assets(
        self, context: dg.ComponentLoadContext, replication_spec: SlingReplicationSpecModel
    ) -> list[dg.AssetsDefinition]:
        path = context.path / replication_spec.path
        replication = yaml.safe_load(path.read_text()) or {}
        op_spec = replication_spec.op or OpSpec()
        base = op_spec.name or Path(replication_spec.path).stem
        translator = SlingComponentTranslator(self, replication_spec, context.path)

        assets = []
        for stream in get_streams_from_replication(replication):
            name = stream["name"]
            single = {**replication, "streams": {name: stream["config"]}}
            op_name = _op_name(base, name)
            if is_change_tracking_stream(replication, name):
                assets.append(
                    self.build_change_tracking_asset(
                        single, name, op_name, op_spec, replication_spec, translator
                    )
                )
            else:
                assets.append(self.build_sling_asset(single, op_name, op_spec, replication_spec, translator))
        return assets

    def build_sling_asset(
        self,
        replication: dict[str, Any],
        op_name: str,
        op_spec: OpSpec,
        replication_spec: SlingReplicationSpecModel,
        translator: SlingComponentTranslator,
    ) -> dg.AssetsDefinition:
        """A plain Sling stream, run exactly as SlingReplicationCollectionComponent runs it."""

        @sling_assets(
            name=op_name,
            op_tags=op_spec.tags,
            replication_config=replication,
            dagster_sling_translator=translator,
            backfill_policy=op_spec.backfill_policy,
            pool=op_spec.pool,
        )
        def _asset(context: dg.AssetExecutionContext):
            yield from self.execute(
                context=context, sling=self.sling_resource, replication_spec_model=replication_spec
            )

        return _asset

    def build_change_tracking_asset(
        self,
        replication: dict[str, Any],
        stream_name: str,
        op_name: str,
        op_spec: OpSpec,
        replication_spec: SlingReplicationSpecModel,
        translator: SlingComponentTranslator,
    ) -> dg.AssetsDefinition:
        """A Change Tracking stream: snapshot first, then only what changed."""
        stream = next(iter(streams_with_default_dagster_meta(get_streams_from_replication(replication), replication)))
        asset_spec = translator.get_asset_spec(stream)
        spec = change_tracking_spec(replication, stream_name, asset_spec.key)
        asset_spec = asset_spec.merge_attributes(
            metadata={
                "change_tracking/source_table": spec.table,
                "change_tracking/target_object": spec.target_object,
                "change_tracking/primary_key": ", ".join(spec.primary_key),
            },
            kinds={"sqlserver"},
        )
        source = self.build_source()

        @dg.multi_asset(
            name=op_name,
            specs=[asset_spec],
            op_tags=op_spec.tags,
            backfill_policy=op_spec.backfill_policy,
            pool=op_spec.pool or spec.pool,
        )
        def _asset(context: dg.AssetExecutionContext):
            yield from self.execute_change_tracking(
                context=context,
                sling=self.sling_resource,
                replication=replication,
                spec=spec,
                source=source,
                replication_spec_model=replication_spec,
                translator=translator,
            )

        return _asset

    def execute_change_tracking(
        self,
        context: dg.AssetExecutionContext,
        sling: SlingResource,
        replication: Mapping[str, Any],
        spec: ChangeTrackedTable,
        source: SqlServerChangeTracking,
        replication_spec_model: SlingReplicationSpecModel,
        translator: SlingComponentTranslator,
    ) -> Iterator[dg.MaterializeResult]:
        """Plan the load from Change Tracking versions, then run that one stream with Sling.

        Override to customize, as with `execute` for plain streams.
        """
        with environ(sling.prepare_environment()):  # the version lookup needs the connections too
            plan, current_version, last_version = plan_for_run(context, spec, source)

        run_config = deepcopy(dict(replication))
        stream = run_config["streams"][spec.table] = {
            key: value
            for key, value in (run_config["streams"][spec.table] or {}).items()
            if key not in _REPLACED_STREAM_KEYS
        }
        stream.update(mode=plan.mode, sql=plan.sql, primary_key=list(spec.primary_key))
        defaults = run_config.get("defaults") or {}
        run_config["defaults"] = {k: v for k, v in defaults.items() if k not in _REPLACED_STREAM_KEYS}

        # Raises if Sling fails, so the version is not advanced.
        logs_before = len(list(sling.stream_raw_logs()))
        events = sling.replicate(
            context=context, replication_config=run_config, dagster_sling_translator=translator
        )
        if "column_metadata" in replication_spec_model.include_metadata:
            events = events.fetch_column_metadata()
        if "row_count" in replication_spec_model.include_metadata:
            events = events.fetch_row_count()

        events = list(events)  # runs Sling
        rows_loaded = parse_rows_loaded("\n".join(list(sling.stream_raw_logs())[logs_before:]))

        for event in events:
            yield dg.MaterializeResult(
                asset_key=context.asset_key,  # one stream per op
                metadata={
                    **(event.metadata or {}),
                    **run_metadata(plan, current_version, last_version),
                    "rows_loaded": rows_loaded,
                },
            )


def parse_rows_loaded(sling_output: str) -> int:
    """Rows Sling loaded, from its log, or -1 if it can't be found."""
    match = re.search(r"inserted (\d+) rows", sling_output)
    return int(match.group(1)) if match else -1


def load_component_tables(defs_yaml: str | Path) -> list[ChangeTrackedTable]:
    """The Change Tracking streams of a ChangeTrackingComponent defs.yaml, as table specs.

    For the command line: reads each replication file, without loading a Dagster project.
    Asset keys here are placeholders; the command line doesn't use them.
    """
    path = Path(defs_yaml)
    data = yaml.safe_load(path.read_text()) or {}
    if "attributes" not in data:
        raise ValueError(
            f"{path} is not a component defs.yaml (it has no `attributes:`). The tables.yaml format "
            "was removed: move the tables into a replication.yaml as streams with "
            "`meta: {change_tracking: true}`. See docs/configuration.md."
        )
    attributes = data["attributes"] or {}
    specs = []
    for replication_spec in attributes.get("replications") or []:
        replication = yaml.safe_load((path.parent / replication_spec["path"]).read_text()) or {}
        for stream in get_streams_from_replication(replication):
            if is_change_tracking_stream(replication, stream["name"]):
                specs.append(change_tracking_spec(replication, stream["name"], dg.AssetKey(stream["name"])))
    if not specs:
        raise ValueError(f"{path}: no streams with meta.change_tracking: true")
    return specs
