#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Stats module - re-exports from airflow.sdk._shared.observability.metrics.stats."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from airflow.sdk._shared.observability.metrics import stats as _stats
from airflow.sdk._shared.observability.metrics.stats import normalize_name_for_stats
from airflow.sdk.configuration import conf
from airflow.sdk.observability.metrics.stats_utils import get_stats_factory

if TYPE_CHECKING:
    from airflow.sdk._shared.observability.metrics.protocols import DeltaType, TimerProtocol

log = logging.getLogger(__name__)


def _ensure_initialized() -> None:
    """
    Configure this process's Task SDK Stats copy on first use.

    Core and the Task SDK import the same shared Stats source under different
    package names, so each copy has its own factory. Long-running components
    initialize only the core copy. Plugin and listener code that imports Stats
    through this module would otherwise emit through ``NoStatsLogger``.
    """
    if _stats._factory is not None:
        return
    try:
        _stats.initialize(
            factory=get_stats_factory(),
            export_legacy_names=conf.getboolean("metrics", "legacy_names_on"),
        )
    except Exception:
        log.warning(
            "Failed to initialize Task SDK Stats; metrics emitted through this Stats copy will not be recorded.",
            exc_info=True,
        )


def initialize(
    *,
    factory: Callable,
    export_legacy_names: bool,
) -> None:
    """Initialize the stats module with a backend factory and legacy name configuration."""
    _stats.initialize(factory=factory, export_legacy_names=export_legacy_names)


def incr(
    stat: str,
    count: int | None = None,
    rate: int | float | None = None,
    *,
    tags: dict[str, Any] | None = None,
) -> None:
    """Increment a counter metric."""
    _ensure_initialized()
    _stats.incr(stat, count=count, rate=rate, tags=tags)


def decr(
    stat: str,
    count: int | None = None,
    rate: int | float | None = None,
    *,
    tags: dict[str, Any] | None = None,
) -> None:
    """Decrement a counter metric."""
    _ensure_initialized()
    _stats.decr(stat, count=count, rate=rate, tags=tags)


def gauge(
    stat: str,
    value: float,
    rate: int | float | None = None,
    delta: bool | None = None,
    *,
    tags: dict[str, Any] | None = None,
) -> None:
    """Set a gauge metric."""
    _ensure_initialized()
    _stats.gauge(stat, value, rate=rate, delta=delta, tags=tags)


def timing(
    stat: str,
    dt: DeltaType,
    *,
    tags: dict[str, Any] | None = None,
) -> None:
    """Record a timing metric."""
    _ensure_initialized()
    _stats.timing(stat, dt, tags=tags)


def timer(
    stat: str | None = None,
    tags: dict[str, Any] | None = None,
    **kwargs,
) -> TimerProtocol:
    """Create a timer that emits a metric when the timed block finishes."""
    _ensure_initialized()
    return _stats.timer(stat, tags=tags, **kwargs)


class Stats:
    """
    Class-based shim providing access to module-level stats functions.

    All attributes delegate to the corresponding module-level function so call-sites
    can use the old ``Stats.incr(…)`` syntax for backwards compatibility.
    """

    initialize = staticmethod(initialize)
    incr = staticmethod(incr)
    decr = staticmethod(decr)
    gauge = staticmethod(gauge)
    timing = staticmethod(timing)
    timer = staticmethod(timer)


__all__ = [
    "Stats",
    "decr",
    "gauge",
    "incr",
    "initialize",
    "normalize_name_for_stats",
    "timer",
    "timing",
]
