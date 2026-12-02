"""Accept DCGM exporter decoration intervals resolved to Pod UID as a separate allocation source."""

from alembic import op

revision = '0004'
down_revision = '0003'
branch_labels = depends_on = None


def upgrade():
    op.execute("""
    ALTER TABLE gpu_allocations DROP CONSTRAINT gpu_allocations_source_check;
    ALTER TABLE gpu_allocations ADD CONSTRAINT gpu_allocations_source_check
        CHECK (source IN ('podresources', 'operator_verified', 'dcgm_podresources'));
    CREATE INDEX allocation_open ON gpu_allocations (cluster_uid, source) WHERE upper_inf(valid_time);
    """)


def downgrade():
    # Explicit operator command only. Derived rows must be removed by the operator before narrowing the check.
    op.execute("""
    DROP INDEX allocation_open;
    ALTER TABLE gpu_allocations DROP CONSTRAINT gpu_allocations_source_check;
    ALTER TABLE gpu_allocations ADD CONSTRAINT gpu_allocations_source_check CHECK (source IN ('podresources', 'operator_verified'));
    """)
