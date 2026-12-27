"""Observation source collectors."""

from .tide import COLLECTOR_ID, COLLECTOR_VERSION, collect_tide

__all__ = ["COLLECTOR_ID", "COLLECTOR_VERSION", "collect_tide"]