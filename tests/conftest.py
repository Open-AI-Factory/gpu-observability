import json
import logging
import os
from uuid import uuid4

# Test-only auth values; set before app.settings is imported. Never reuse outside tests.
os.environ.setdefault('OBS_AUTH_MODE', 'dev')  # unset means oidc (production default)
os.environ.setdefault('OBS_JWT_SECRET', 'test-only-signing-key-0123456789abcdef')
os.environ.setdefault('OBS_DEV_USERS', 'admin:admin:obs.admin;viewer:viewer:obs.read;scheduler:scheduler:obs.read obs.scheduler.resolve')

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text

from app.repositories.database import Database


def pytest_sessionstart(session):
    if os.getenv('CI', '').lower() in {'1','true'} and not os.getenv('OBS_TEST_DATABASE_URL'):
        raise pytest.UsageError('CI requires OBS_TEST_DATABASE_URL; PostgreSQL checks must not be skipped')


@pytest.fixture
def audit_log():
    """Parsed obs.audit events emitted during the test."""
    events = []
    handler = logging.Handler()
    handler.emit = lambda record: events.append(json.loads(record.getMessage()))
    logger = logging.getLogger("obs.audit")
    logger.addHandler(handler)
    yield events
    logger.removeHandler(handler)


@pytest.fixture
def database(monkeypatch):
    url = os.getenv("OBS_TEST_DATABASE_URL")
    if not url:
        pytest.skip("OBS_TEST_DATABASE_URL is required for PostgreSQL integration tests")
    # Each test owns one fresh schema. Production tables are never truncated or downgraded.
    schema = "test_" + uuid4().hex
    admin = create_engine(url, hide_parameters=True)
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    db = Database("")
    db.engine = create_engine(url, hide_parameters=True, connect_args={"options": f"-c search_path={schema},public"})
    monkeypatch.setenv("OBS_DATABASE_URL", url)
    try:
        with db.engine.begin() as connection:
            assert connection.scalar(text("SELECT current_schema()")) == schema
            config = Config("alembic.ini")
            config.set_main_option("version_table_schema", schema)
            config.attributes["connection"] = connection
            command.upgrade(config, "head")
            assert connection.scalar(text("SELECT count(*) FROM pg_tables WHERE schemaname=:schema"), {"schema": schema}) == 14
        yield db
    finally:
        db.close()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()
