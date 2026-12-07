"""Superset configuration for the MediCitas analytics plane (decisions D08.4, D08.5 and D09.5).

Every secret and connection detail comes from the environment; nothing sensitive is stored in the
repository or in the image. Loaded by Superset through PYTHONPATH=/app/pythonpath.
"""

import os
from urllib.parse import quote


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} must be set for Superset")
    return value


def _metadata_database_uri() -> str:
    user = os.environ.get("SUPERSET_DB_USER", "superset_owner")
    password = quote(_required("SUPERSET_DB_PASSWORD"), safe="")
    host = os.environ.get("SUPERSET_DB_HOST", "analytics-postgres")
    port = os.environ.get("SUPERSET_DB_PORT", "5432")
    name = os.environ.get("SUPERSET_DB_NAME", "superset")
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{name}"


SECRET_KEY = _required("SUPERSET_SECRET_KEY")
SQLALCHEMY_DATABASE_URI = _metadata_database_uri()

# Chart data cache on the persistent volume medicitas-superset-home. The pipeline invalidates it
# after each publication; the timeout bounds staleness if an invalidation is ever missed.
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": "/app/superset_home/cache",
    "CACHE_DEFAULT_TIMEOUT": 3600,
    "CACHE_KEY_PREFIX": "medicitas_data_",
}
# POST /api/v1/cachekey/invalidate only deletes keys recorded in the metadata database, which needs
# this flag. Superset 5.0.0 still never commits those rows (Etapa 0, step 0.6), so the pipeline
# invalidates by updating each exposed dataset (its changed_on is part of the chart cache key).
# The flag stays on so the endpoint works as soon as Superset records the keys.
STORE_CACHE_KEYS_IN_METADATA_DB = True

# Minimal feature set: no Jinja templating, so a clinic account cannot inject SQL through
# template parameters (decision D09.2).
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": False,
}

# No sample data and no anonymous access.
SUPERSET_LOAD_EXAMPLES = False
PUBLIC_ROLE_LIKE = None
