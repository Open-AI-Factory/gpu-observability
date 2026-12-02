"""Profile session ledger: explicit detailed/diagnostic requests; terminal rows are retained as history."""

from alembic import op

revision = '0005'
down_revision = '0004'
branch_labels = depends_on = None


def upgrade():
    op.execute("""
    CREATE TABLE profile_sessions (
        session_id text PRIMARY KEY CHECK (session_id ~ '^ps-[0-9A-HJKMNP-TV-Z]{26}$'),
        cluster_uid text NOT NULL REFERENCES clusters, namespace_uid text NOT NULL,
        workload_id text NOT NULL REFERENCES workloads, run_id text NOT NULL REFERENCES workload_runs,
        pod_uids text[] NOT NULL CHECK (cardinality(pod_uids) >= 1), node_names text[] NOT NULL,
        mode text NOT NULL CHECK (mode IN ('detailed', 'diagnostic')),
        state text NOT NULL CHECK (state IN ('requested', 'active', 'expired', 'stopped', 'completed', 'failed')),
        trigger_source text NOT NULL, trigger_event_id text,
        requested_by_issuer text NOT NULL, requested_by_sub text NOT NULL, idempotency_key text,
        request jsonb NOT NULL, capability_profile text NOT NULL, reason_codes text[] NOT NULL DEFAULT '{}',
        created_at timestamptz NOT NULL, started_at timestamptz, expires_at timestamptz NOT NULL, ended_at timestamptz,
        stop_reason text CHECK (stop_reason IN ('ttl', 'user_request', 'budget_exceeded', 'workload_finished', 'controller_error')),
        actuation jsonb NOT NULL DEFAULT '{}', result_summary jsonb NOT NULL DEFAULT '{}', updated_at timestamptz NOT NULL,
        CHECK ((state IN ('requested', 'active')) = (ended_at IS NULL)),
        CHECK ((state IN ('requested', 'active')) = (stop_reason IS NULL)),
        CHECK (expires_at > created_at)
    );
    CREATE UNIQUE INDEX profile_session_request_key ON profile_sessions (cluster_uid, requested_by_issuer, requested_by_sub, idempotency_key)
        WHERE idempotency_key IS NOT NULL;
    CREATE INDEX profile_session_workload_time ON profile_sessions (workload_id, created_at);
    CREATE INDEX profile_session_open ON profile_sessions (cluster_uid, expires_at) WHERE state IN ('requested', 'active');
    """)


def downgrade():
    # Explicit operator command only; the API never runs migrations or destructive DDL.
    op.execute('DROP TABLE profile_sessions')
