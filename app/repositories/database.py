"""Bounded PostgreSQL connections. Schema changes run through Alembic, never API startup."""

from contextlib import contextmanager

from sqlalchemy import create_engine, event, make_url, text
from sqlalchemy.exc import SQLAlchemyError

from app.schemas.errors import ApiError
from app import settings

# The login role (session_user), not a role switched to later: these attributes bypass every grant.
PRIVILEGED_ROLE_SQL = "SELECT rolsuper OR rolcreaterole OR rolbypassrls FROM pg_roles WHERE rolname = session_user"


def reject_privileged_role(dbapi_connection, _record) -> None:
    """Fail closed on every new connection: the API must log in with a DML-only role, never a superuser."""
    with dbapi_connection.cursor() as cursor:
        cursor.execute(PRIVILEGED_ROLE_SQL)
        privileged = cursor.fetchone()[0]
    dbapi_connection.rollback()
    if privileged:
        dbapi_connection.close()
        raise ApiError(503, "BACKEND_UNAVAILABLE", "metadata database login role is privileged; use a DML-only role",
                       {"backend": "metadata", "reason": "privileged_role"})


LOCAL_HOSTS = {"", "localhost", "127.0.0.1", "::1"}
VERIFIED_SSLMODES = {"verify-full", "verify-ca"}


def _values(value) -> list[str]:
    return [] if value is None else [value] if isinstance(value, str) else list(value)


def _is_local(host: str) -> bool:
    """Unix socket path, loopback name or address, optionally with ':port'. Anything unclear counts as remote."""
    bare = host.strip().strip("[]")
    return bare.startswith("/") or bare in LOCAL_HOSTS or bare.rsplit(":", 1)[0] in LOCAL_HOSTS


def require_tls_for_remote(url: str) -> None:
    """A remote database must be reached over TLS with a verified server certificate (libpq sslmode)."""
    parsed = make_url(url)
    hosts = [h for raw in _values(parsed.host) + _values(parsed.query.get("host")) for h in raw.split(",")]
    sslmode = (_values(parsed.query.get("sslmode")) or [""])[-1]
    if not all(_is_local(h) for h in hosts) and sslmode not in VERIFIED_SSLMODES:
        # The message never echoes the URL: it carries the password.
        raise ValueError("OBS_DATABASE_URL points to a remote host; add sslmode=verify-full (or verify-ca) "
                         "and sslrootcert=<CA file> to the URL")


class Database:
    def __init__(self, url: str):
        if url and not url.startswith("postgresql+psycopg://"):
            raise ValueError("OBS_DATABASE_URL must use postgresql+psycopg")
        if url:
            require_tls_for_remote(url)
        self.engine = create_engine(
            url, pool_size=settings.DB_POOL_SIZE, max_overflow=0, pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS, pool_pre_ping=True,
            hide_parameters=True, connect_args={"connect_timeout": 5, "options": "-c statement_timeout=5000 -c lock_timeout=2000"},
        ) if url else None
        if self.engine is not None:
            event.listen(self.engine, "connect", reject_privileged_role)

    @contextmanager
    def transaction(self):
        if self.engine is None:
            raise ApiError(503, "BACKEND_UNAVAILABLE", "metadata database is not configured", {"backend": "metadata"})
        try:
            with self.engine.begin() as connection:
                yield connection
        except SQLAlchemyError as exc:
            raise ApiError(503, "BACKEND_UNAVAILABLE", "metadata database operation failed", {"backend": "metadata"}) from exc

    def check(self) -> str:
        with self.transaction() as connection:
            return connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one()

    def close(self) -> None:
        if self.engine is not None:
            self.engine.dispose()
