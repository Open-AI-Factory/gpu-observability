"""Runtime settings. Every value comes from the environment; no cluster-specific constant lives in code."""

import os

API_PREFIX = "/api/v1"
SCHEMA_VERSION = "gpuorc.api.v1"  # envelope contract version (record schemas carry their own)

PROMETHEUS_URL = os.getenv("OBS_PROMETHEUS_URL", "http://localhost:9090")
LOKI_URL = os.getenv("OBS_LOKI_URL", "http://localhost:3100")
PYROSCOPE_URL = os.getenv("OBS_PYROSCOPE_URL", "http://localhost:4040")
DATABASE_URL = os.getenv("OBS_DATABASE_URL", "")  # empty = metadata DB not connected (BFF v0)

PAGE_LIMIT_DEFAULT = int(os.getenv("OBS_PAGE_LIMIT_DEFAULT", "50"))
PAGE_LIMIT_MAX = int(os.getenv("OBS_PAGE_LIMIT_MAX", "500"))
