"""Persist full transaction IDs for event snapshot pagination."""

from alembic import op

revision = '0002'
down_revision = '0001'
branch_labels = None
depends_on = None


def upgrade():
    op.execute('ALTER TABLE workload_events ADD COLUMN transaction_id xid8 NOT NULL DEFAULT pg_current_xact_id()')
    op.execute('ALTER TABLE workload_status_history ADD COLUMN transaction_id xid8 NOT NULL DEFAULT pg_current_xact_id()')


def downgrade():
    op.execute('ALTER TABLE workload_status_history DROP COLUMN transaction_id')
    op.execute('ALTER TABLE workload_events DROP COLUMN transaction_id')
