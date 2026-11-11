from alembic import command
from alembic.config import Config
import pytest
from sqlalchemy import inspect, text
from sqlalchemy.exc import IntegrityError

from app.repositories.database import Database
from app.schemas.errors import ApiError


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
