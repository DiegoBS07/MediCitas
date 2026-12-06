"""Immutable configuration loaded from the environment (execution spaces, lake paths, DSNs)."""

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.config.settings import (
    AnalyticsConfig,
    ConfigurationError,
    PostgresConnection,
    SparkSettings,
    ThriftEndpoint,
)
from medicitas_analytics.config.spaces import ExecutionSpace

__all__ = [
    "AnalyticsConfig",
    "ConfigurationError",
    "ExecutionSpace",
    "LakePaths",
    "PostgresConnection",
    "SparkSettings",
    "ThriftEndpoint",
]
