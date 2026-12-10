import secrets
from uuid import uuid4

from alembic import command
from alembic.config import Config
import pytest
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from app.repositories.database import PRIVILEGED_ROLE_SQL, Database, reject_privileged_role
from app.schemas.errors import ApiError


class FakeConnection:
    """DBAPI connection stub answering the login-role privilege query."""

    def __init__(self, privileged):
        self.privileged, self.closed, self.rolled_back, self.sql = privileged, False, False, []

    def cursor(self):
        connection = self

        class Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, sql):
                connection.sql.append(sql)

            def fetchone(self):
                return (connection.privileged,)

        return Cursor()

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


def test_privileged_login_role_is_refused_on_connect():
    allowed = FakeConnection(False)
    reject_privileged_role(allowed, None)
    assert allowed.sql == [PRIVILEGED_ROLE_SQL] and allowed.rolled_back and not allowed.closed
    refused = FakeConnection(True)
    with pytest.raises(ApiError) as error:
        reject_privileged_role(refused, None)
    assert refused.closed and error.value.status_code == 503 and error.value.details["reason"] == "privileged_role"


@pytest.mark.parametrize("url,allowed", [
    ("postgresql+psycopg://u:s3cretpw@127.0.0.1:55432/db", True),
    ("postgresql+psycopg://u:s3cretpw@localhost/db", True),
    ("postgresql+psycopg://u:s3cretpw@[::1]:5432/db", True),
    ("postgresql+psycopg://u:s3cretpw@/db?host=/var/run/postgresql", True),
    ("postgresql+psycopg://u:s3cretpw@db.internal:5432/db?sslmode=verify-full&sslrootcert=/run/ca.crt", True),
    ("postgresql+psycopg://u:s3cretpw@10.0.0.5/db?sslmode=verify-ca&sslrootcert=/run/ca.crt", True),
    ("postgresql+psycopg://u:s3cretpw@db.internal:5432/db", False),
    ("postgresql+psycopg://u:s3cretpw@db.internal:5432/db?sslmode=require", False),  # encrypted but server not verified
    ("postgresql+psycopg://u:s3cretpw@db.internal:5432/db?sslmode=prefer", False),
    ("postgresql+psycopg://u:s3cretpw@127.0.0.1/db?host=db.internal", False),
    ("postgresql+psycopg://u:s3cretpw@localhost/db?host=localhost,db.internal", False),
])
def test_remote_database_requires_verified_tls(url, allowed):
    if allowed:
        Database(url).close()
        return
    with pytest.raises(ValueError, match="sslmode=verify-full") as error:
        Database(url)
    assert "s3cretpw" not in str(error.value) and "db.internal" not in str(error.value)


def test_real_login_roles_are_checked_on_connect(database):
    url = database.engine.url
    with database.engine.connect() as connection:
        privileged, can_create_role = connection.execute(
            text("SELECT rolsuper OR rolcreaterole OR rolbypassrls, rolsuper OR rolcreaterole FROM pg_roles WHERE rolname = session_user")).one()
    owner = Database(url.render_as_string(hide_password=False))
    try:
        if privileged:
            with pytest.raises(ApiError) as error, owner.transaction() as connection:
                connection.scalar(text("SELECT 1"))
            assert error.value.details["reason"] == "privileged_role"
    finally:
        owner.close()
    if not can_create_role:
        pytest.skip("the test database role cannot create a temporary DML-only role")
    role, password = "obs_test_" + uuid4().hex[:12], secrets.token_urlsafe(24)  # url-safe: no quoting needed
    with database.engine.begin() as connection:
        connection.execute(text(f"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS PASSWORD '{password}'"))
    app = Database(url.set(username=role, password=password).render_as_string(hide_password=False))
    try:
        with app.transaction() as connection:
            assert connection.scalar(text("SELECT session_user")) == role
    finally:
        app.close()
        try:
            with database.engine.begin() as connection:
                connection.execute(text(f"DROP ROLE IF EXISTS {role}"))
        except SQLAlchemyError:
            pass  # a leftover obs_test_* role is harmless; drop it by hand if a run is killed


def test_migration_is_repeatable_and_foreign_keys_are_enforced(database):
    with database.engine.begin() as connection:
        config = Config("alembic.ini")
        config.set_main_option("version_table_schema", connection.scalar(text("SELECT current_schema()")))
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
        assert len(inspect(connection).get_table_names()) == 14  # 13 tables and alembic_version.
    assert database.check() == "0005"
    with pytest.raises(IntegrityError):
        with database.engine.begin() as connection:
            connection.execute(text("INSERT INTO source_checkpoints(cluster_uid,source) VALUES ('unknown','pods')"))


def test_valid_time_excludes_overlap_and_accepts_adjacent_intervals(database):
    with database.engine.begin() as connection:
        connection.execute(text("INSERT INTO clusters VALUES ('cluster','test',now())"))
    sql = text("""INSERT INTO resource_relations(cluster_uid,child_uid,parent_uid,relation_type,valid_time,source,observed_at)
                  VALUES ('cluster','pod','owner','owner',CAST(:period AS tstzrange),'kubernetes',now())""")
    with database.engine.begin() as connection:
        connection.execute(sql, {"period": "[2026-09-10T00:00Z,2026-09-10T01:00Z)"})
        connection.execute(sql, {"period": "[2026-09-10T01:00Z,)"})
    for period in ("[2026-09-10T00:30Z,2026-09-10T02:00Z)", "(,2026-09-09T00:00Z)", "empty"):
        with pytest.raises(IntegrityError):
            with database.engine.begin() as connection:
                connection.execute(sql, {"period": period})


def test_database_failure_is_closed_and_does_not_disclose_credentials():
    with pytest.raises(ApiError) as failure:
        Database("").check()
    assert failure.value.status_code == 503 and failure.value.details == {"backend": "metadata"}
    assert "postgresql" not in failure.value.message
