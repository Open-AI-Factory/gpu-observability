"""Immutable, expiring observation pages."""

from alembic import op

revision = '0003'
down_revision = '0002'
branch_labels = depends_on = None


def upgrade():
    op.execute('''CREATE TABLE query_snapshots (
        snapshot_id text PRIMARY KEY, expires_at timestamptz NOT NULL, data jsonb NOT NULL,
        byte_size integer NOT NULL CHECK (byte_size>=0)
    )''')
    op.create_index('query_snapshots_expiry', 'query_snapshots', ['expires_at'])


def downgrade():
    op.drop_table('query_snapshots')
