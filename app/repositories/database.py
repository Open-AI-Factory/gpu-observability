"""Bounded PostgreSQL connections. Schema changes run through Alembic, never API startup."""

from contextlib import contextmanager

from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from app.schemas.errors import ApiError
from app import settings


class Database:
    def __init__(self, url: str):
        if url and not url.startswith("postgresql+psycopg://"):
            raise ValueError("OBS_DATABASE_URL must use postgresql+psycopg")
        self.engine = create_engine(
            url, pool_size=settings.DB_POOL_SIZE, max_overflow=0, pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS, pool_pre_ping=True,
            hide_parameters=True, connect_args={"connect_timeout": 5, "options": "-c statement_timeout=5000 -c lock_timeout=2000"},
        ) if url else None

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
