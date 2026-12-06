"""Facade over the Hive Metastore through Spark SQL (decision D04.5; step 7.2 adds the swaps)."""

from medicitas_analytics.infrastructure.catalog.metastore import MetastoreCatalog, location_path

__all__ = ["MetastoreCatalog", "location_path"]
