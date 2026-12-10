"""Runtime settings. Every value comes from the environment; no cluster-specific constant lives in code."""

import os
import json
import re

API_PREFIX = "/api/v1"
SCHEMA_VERSION = "gpuorc.api.v1"  # envelope contract version (record schemas carry their own)
CORRELATION_HEADER = "X-GPUORC-Correlation-Id"
CAPABILITY_PROFILES = ("full_gpu", "mig_dcp_off", "vm_passthrough", "amd_mi3xx", "amd_virtualized", "unmeasured")

# --- backends -----------------------------------------------------------------
PROMETHEUS_URL = os.getenv("OBS_PROMETHEUS_URL", "http://localhost:9090")
LOKI_URL = os.getenv("OBS_LOKI_URL", "http://localhost:3100")
PYROSCOPE_URL = os.getenv("OBS_PYROSCOPE_URL", "http://localhost:4040")
DATABASE_URL = os.getenv("OBS_DATABASE_URL", "")  # empty = metadata DB not connected (BFF v0)
DB_POOL_SIZE = int(os.getenv('OBS_DB_POOL_SIZE', '5'))
DB_POOL_TIMEOUT_SECONDS = float(os.getenv('OBS_DB_POOL_TIMEOUT_SECONDS', '5'))
if not 2 <= DB_POOL_SIZE <= 100 or not 0 < DB_POOL_TIMEOUT_SECONDS <= 60:
    raise ValueError('OBS_DB_POOL_SIZE must be 2..100 and OBS_DB_POOL_TIMEOUT_SECONDS must be >0 and <=60')
READY_REQUIRED_SOURCES = frozenset(s.strip() for s in os.getenv('OBS_READY_REQUIRED_SOURCES', 'postgresql,tsdb,kubernetes,loki,pyroscope').split(',') if s.strip())
if not READY_REQUIRED_SOURCES or not READY_REQUIRED_SOURCES <= {'postgresql','tsdb','kubernetes','loki','pyroscope'}:
    raise ValueError('OBS_READY_REQUIRED_SOURCES must be a nonempty subset of postgresql,tsdb,kubernetes,loki,pyroscope')
# Request body cap, enforced before routing, authentication and body parsing (413 above it).
MAX_BODY_BYTES = int(os.getenv("OBS_MAX_BODY_BYTES", "65536"))
if not 1024 <= MAX_BODY_BYTES <= 16 * 1024 * 1024:
    raise ValueError("OBS_MAX_BODY_BYTES must be 1024..16777216")
BACKEND_TIMEOUT_SECONDS = float(os.getenv("OBS_BACKEND_TIMEOUT_SECONDS", "5"))
BACKEND_MAX_BYTES = int(os.getenv("OBS_BACKEND_MAX_BYTES", "16777216"))
TSDB_MAX_SERIES = int(os.getenv("OBS_TSDB_MAX_SERIES", "5000"))
TSDB_MAX_POINTS = int(os.getenv("OBS_TSDB_MAX_POINTS", "250000"))
METRICS_MAX_RANGE_SECONDS = int(os.getenv("OBS_METRICS_MAX_RANGE_SECONDS", "604800"))
METRIC_CATALOG_PATH = os.getenv("OBS_METRIC_CATALOG_PATH", "")
CLUSTER_UID = os.getenv("OBS_CLUSTER_UID", "")
CLUSTER_NAME = os.getenv("OBS_CLUSTER_NAME", "")
CLUSTER_ALIASES = tuple(filter(None, os.getenv("OBS_CLUSTER_ALIASES", "").split(",")))
PROMETHEUS_CLUSTER_ID = os.getenv("OBS_PROMETHEUS_CLUSTER_ID", "")
GPU_CACHE_SECONDS = int(os.getenv("OBS_GPU_CACHE_SECONDS", "30"))
GPU_CACHE_STALE_SECONDS = int(os.getenv("OBS_GPU_CACHE_STALE_SECONDS", "120"))
KUBE_API_URL = os.getenv("OBS_KUBE_API_URL", "")
KUBE_TOKEN_FILE = os.getenv("OBS_KUBE_TOKEN_FILE", "")
KUBE_CA_FILE = os.getenv("OBS_KUBE_CA_FILE", "")
KUBE_CONFIG = os.getenv("OBS_KUBE_CONFIG", "")
KUBE_MAX_NODES = int(os.getenv("OBS_KUBE_MAX_NODES", "5000"))
KUBE_MAX_OBJECTS = int(os.getenv("OBS_KUBE_MAX_OBJECTS", "10000"))
KUBE_MAX_OBJECT_BYTES = int(os.getenv("OBS_KUBE_MAX_OBJECT_BYTES", "262144"))
KUBE_CAPABILITY_LABEL = os.getenv("OBS_KUBE_CAPABILITY_LABEL", "gpuorc.io/capability-profile")
NODE_CAPABILITY_PROFILES = json.loads(os.getenv("OBS_NODE_CAPABILITY_PROFILES", "{}"))
if not isinstance(NODE_CAPABILITY_PROFILES, dict) or any(not isinstance(node, str) or profile not in CAPABILITY_PROFILES for node, profile in NODE_CAPABILITY_PROFILES.items()):
    raise ValueError("OBS_NODE_CAPABILITY_PROFILES must map node names to capability profiles")
PASSTHROUGH_RESOURCES = tuple(filter(None, os.getenv("OBS_PASSTHROUGH_RESOURCES", "").split(",")))
TOPOLOGY_SNAPSHOT_PATH = os.getenv("OBS_TOPOLOGY_SNAPSHOT_PATH", "")
TOPOLOGY_MAX_AGE_SECONDS = int(os.getenv("OBS_TOPOLOGY_MAX_AGE_SECONDS", "86400"))
# Blackbox ICMP probe job for node-to-node RTT. The target instance is a node InternalIP.
RTT_PROBE_JOB = os.getenv("OBS_RTT_PROBE_JOB", "gpuorc-rtt")
# DCGM exporter decoration -> Pod UID allocation intervals. 0 disables the sync.
ALLOCATION_SYNC_SECONDS = int(os.getenv("OBS_ALLOCATION_SYNC_SECONDS", "30"))
if ALLOCATION_SYNC_SECONDS < 0:
    raise ValueError("OBS_ALLOCATION_SYNC_SECONDS must be >= 0")

# --- profiling sessions ----------------------------------------------
# none      : record sessions only; collection mode is not changed (sessions stay requested).
# pod_label : label target Pods so the detailed-collection relabel/Pyroscope discovery selects them (needs pods get/patch RBAC).
PROFILE_ACTUATION = os.getenv("OBS_PROFILE_ACTUATION", "none")
PROFILE_POD_LABELS = json.loads(os.getenv("OBS_PROFILE_POD_LABELS", '{"gpuorc.io/collect-mode": "detailed"}'))
PROFILE_MAX_SESSIONS_PER_CLUSTER = int(os.getenv("OBS_PROFILE_MAX_SESSIONS_PER_CLUSTER", "2"))
PROFILE_MAX_SESSIONS_PER_NODE = int(os.getenv("OBS_PROFILE_MAX_SESSIONS_PER_NODE", "1"))
# Below the cluster limit, so one tenant namespace cannot hold every cluster slot.
PROFILE_MAX_SESSIONS_PER_NAMESPACE = int(os.getenv("OBS_PROFILE_MAX_SESSIONS_PER_NAMESPACE", "1"))
PROFILE_RECONCILE_SECONDS = float(os.getenv("OBS_PROFILE_RECONCILE_SECONDS", "5"))
PYROSCOPE_PROFILE_TYPE = os.getenv("OBS_PYROSCOPE_PROFILE_TYPE", "process_cpu:cpu:nanoseconds:cpu:nanoseconds")
if (PROFILE_ACTUATION not in {"none", "pod_label"} or not isinstance(PROFILE_POD_LABELS, dict)
        or any(not isinstance(k, str) or not isinstance(v, str) or not k or k == "gpuorc.io/profile-session" for k, v in PROFILE_POD_LABELS.items())
        or PROFILE_MAX_SESSIONS_PER_CLUSTER < 1 or PROFILE_MAX_SESSIONS_PER_NODE < 1 or PROFILE_MAX_SESSIONS_PER_NAMESPACE < 1
        or PROFILE_RECONCILE_SECONDS <= 0
        or not re.fullmatch(r"[a-z_]+:[a-z_]+:[a-z_]+:[a-z_]+:[a-z_]+", PYROSCOPE_PROFILE_TYPE)):
    raise ValueError("invalid OBS_PROFILE_* or OBS_PYROSCOPE_PROFILE_TYPE setting")

# --- paging --------------------------------------------------------------------
PAGE_LIMIT_DEFAULT = int(os.getenv("OBS_PAGE_LIMIT_DEFAULT", "50"))
PAGE_LIMIT_MAX = int(os.getenv("OBS_PAGE_LIMIT_MAX", "500"))
CURSOR_LIMIT_DEFAULT = int(os.getenv("OBS_CURSOR_LIMIT_DEFAULT", "100"))
CURSOR_SECRET = os.getenv("OBS_CURSOR_SECRET", "")

# --- auth ----------------------------------------------------------------------
# dev  : this service issues HS256 tokens for OBS_DEV_USERS (local development only; must be set explicitly).
# oidc : tokens come directly from Keycloak; this API only verifies its JWKS (RS256).
# Unset or empty means production: oidc. Startup refuses an unknown mode or incomplete settings (deps/auth.py).
AUTH_MODE = (os.getenv("OBS_AUTH_MODE") or "oidc").strip().lower()
TOKEN_TTL_SECONDS = int(os.getenv("OBS_TOKEN_TTL_SECONDS", "3600"))
# Issued tokens cannot be revoked (no jti deny list), so their lifetime is the exposure window.
if not 60 <= TOKEN_TTL_SECONDS <= 3600:
    raise ValueError("OBS_TOKEN_TTL_SECONDS must be 60..3600")
# Swagger UI, ReDoc and /openapi.json: on in dev mode, otherwise only with OBS_API_DOCS=true.
# The contract stays available offline: python -m app.components openapi <component>.
API_DOCS = (os.getenv("OBS_API_DOCS") or ("true" if AUTH_MODE == "dev" else "false")).strip().lower() == "true"

# No defaults: dev mode refuses to start without a unique secret (>= 32 bytes), and has no accounts unless set.
DEV_JWT_SECRET = os.getenv("OBS_JWT_SECRET", "")
DEV_JWT_SECRET_MIN_BYTES = 32
DEV_ISSUER = os.getenv("OBS_DEV_ISSUER", "gpuorc-dev")
DEV_AUDIENCE = os.getenv("OBS_DEV_AUDIENCE", "obs-api")
# "user:password:scope scope;user2:password2:scope" — prototype accounts, dev mode only
DEV_USERS = os.getenv("OBS_DEV_USERS", "")

OIDC_ISSUER = os.getenv("OBS_OIDC_ISSUER", "")  # e.g. https://keycloak.example/realms/gpuorc
OIDC_AUDIENCE = os.getenv("OBS_OIDC_AUDIENCE", "obs-api")
OIDC_JWKS_URL = os.getenv("OBS_OIDC_JWKS_URL", f"{OIDC_ISSUER}/protocol/openid-connect/certs" if OIDC_ISSUER else "")
OIDC_TOKEN_URL = os.getenv("OBS_OIDC_TOKEN_URL", f"{OIDC_ISSUER}/protocol/openid-connect/token" if OIDC_ISSUER else "")
OIDC_AUTHORIZATION_URL = os.getenv("OBS_OIDC_AUTHORIZATION_URL", f"{OIDC_ISSUER}/protocol/openid-connect/auth" if OIDC_ISSUER else "")
OIDC_CLIENT_ID = os.getenv("OBS_OIDC_CLIENT_ID", "obs-api")
OIDC_SWAGGER_CLIENT_ID = os.getenv("OBS_OIDC_SWAGGER_CLIENT_ID", "obs-api-swagger")
OIDC_JWKS_CACHE_SECONDS = int(os.getenv("OBS_OIDC_JWKS_CACHE_SECONDS", "600"))
