"""Sling connections declared inline, instead of as environment variables set outside Dagster.

Sling finds a connection by name in its env file or in an environment variable of that
name. The variable can hold a URL (`sqlserver://...`) or a JSON object of connection
properties (`{"type": "sqlserver", "host": ...}`). Inline connections use the JSON form:
each one is put in the environment, under its name, only while a table is being synced.
"""

import json
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from .config import _check_identifier


def connection_env(connections: Mapping[str, Mapping[str, Any]] | None) -> dict[str, str]:
    """Environment variables, name -> JSON properties, that define these Sling connections."""
    env = {}
    for name, properties in (connections or {}).items():
        _check_identifier(name, "connection name")
        if not properties.get("type"):
            raise ValueError(f"connection {name!r} needs a 'type', e.g. sqlserver or snowflake")
        # Drop unset properties so Sling uses its own defaults for them.
        env[name] = json.dumps({key: value for key, value in properties.items() if value is not None})
    return env


@contextmanager
def sling_connections(connections: Mapping[str, Mapping[str, Any]] | None) -> Iterator[None]:
    """Make inline connections visible to Sling for the duration of the block.

    An inline connection replaces an environment variable of the same name while the block
    runs. The previous environment is restored afterwards.
    """
    env = connection_env(connections)
    previous = {name: os.environ.get(name) for name in env}
    os.environ.update(env)
    try:
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
