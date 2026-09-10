import os

from alembic import context
from sqlalchemy import create_engine, pool

url = os.environ.get("OBS_DATABASE_URL", "")
if not url.startswith("postgresql+psycopg://"):
    raise RuntimeError("OBS_DATABASE_URL must use postgresql+psycopg for migrations")

def migrate(connection):
    context.configure(connection=connection, version_table_schema=context.config.get_main_option("version_table_schema") or None)
    with context.begin_transaction():
        context.run_migrations()


if context.is_offline_mode():
    context.configure(url=url, literal_binds=True, dialect_opts={"paramstyle": "named"})
    with context.begin_transaction():
        context.run_migrations()
elif context.config.attributes.get("connection") is not None:
    migrate(context.config.attributes["connection"])
else:
    engine = create_engine(url, poolclass=pool.NullPool, hide_parameters=True)
    with engine.connect() as connection:
        migrate(connection)
    engine.dispose()
