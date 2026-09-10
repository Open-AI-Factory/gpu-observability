"""Persist identity, valid-time relations and observed lifecycle facts."""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
    CREATE EXTENSION IF NOT EXISTS btree_gist;
    CREATE TABLE clusters (
        cluster_uid text PRIMARY KEY, name text NOT NULL,
        observed_at timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE source_checkpoints (
        cluster_uid text NOT NULL REFERENCES clusters, source text NOT NULL,
        resource_version text NOT NULL DEFAULT '', observed_at timestamptz,
        last_success_at timestamptz, last_relist_at timestamptz, gap_since timestamptz,
        available boolean NOT NULL DEFAULT false, synced boolean NOT NULL DEFAULT false,
        reason_code text, generation integer NOT NULL DEFAULT 0,
        PRIMARY KEY (cluster_uid, source)
    );
    CREATE TABLE resource_objects (
        cluster_uid text NOT NULL REFERENCES clusters, resource text NOT NULL, uid text NOT NULL,
        api_version text NOT NULL, kind text NOT NULL, name text NOT NULL,
        namespace text, namespace_uid text, resource_version text NOT NULL,
        data jsonb NOT NULL, source_timestamp timestamptz, observed_at timestamptz NOT NULL,
        deleted_at timestamptz,
        PRIMARY KEY (cluster_uid, resource, uid)
    );
    CREATE INDEX resource_uid ON resource_objects (cluster_uid, uid);
    CREATE INDEX resource_namespace ON resource_objects (cluster_uid, namespace_uid, resource);
    CREATE UNIQUE INDEX resource_live_name ON resource_objects (cluster_uid, resource, coalesce(namespace, ''), name) WHERE deleted_at IS NULL;
    CREATE TABLE resource_relations (
        relation_id bigserial PRIMARY KEY, cluster_uid text NOT NULL REFERENCES clusters,
        child_uid text NOT NULL, parent_uid text NOT NULL, relation_type text NOT NULL,
        namespace_uid text, valid_time tstzrange NOT NULL,
        source text NOT NULL, observed_at timestamptz NOT NULL,
        CHECK (NOT isempty(valid_time) AND lower(valid_time) IS NOT NULL AND isfinite(lower(valid_time)) AND lower_inc(valid_time) AND NOT upper_inc(valid_time)),
        EXCLUDE USING gist (cluster_uid WITH =, child_uid WITH =, relation_type WITH =, valid_time WITH &&)
    );
    CREATE TABLE workloads (
        workload_id text PRIMARY KEY, cluster_uid text NOT NULL REFERENCES clusters,
        namespace_uid text NOT NULL, namespace text NOT NULL, name text NOT NULL, kind text NOT NULL,
        owner_uid text NOT NULL, identity_source text NOT NULL,
        primary_type text NOT NULL DEFAULT 'UNKNOWN', platform_type text,
        status text, reason text, submitted_at timestamptz NOT NULL, latest_run_id text,
        data jsonb NOT NULL DEFAULT '{}', observed_at timestamptz NOT NULL, deleted_at timestamptz
    );
    CREATE INDEX workload_namespace ON workloads (cluster_uid, namespace_uid, submitted_at);
    CREATE TABLE workload_runs (
        run_id text PRIMARY KEY, workload_id text NOT NULL REFERENCES workloads,
        cluster_uid text NOT NULL REFERENCES clusters, namespace_uid text NOT NULL,
        identity_source text NOT NULL, status text, reason text,
        submitted_at timestamptz NOT NULL, first_scheduled_at timestamptz,
        first_running_at timestamptz, completed_at timestamptz,
        retry_count integer NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
        data jsonb NOT NULL DEFAULT '{}', observed_at timestamptz NOT NULL
    );
    CREATE INDEX run_workload ON workload_runs (workload_id, submitted_at);
    CREATE TABLE tenant_bindings (
        binding_id text PRIMARY KEY, cluster_uid text NOT NULL REFERENCES clusters,
        issuer text NOT NULL CHECK (issuer <> ''), principal_sub text NOT NULL CHECK (principal_sub <> ''),
        tenant_id text NOT NULL CHECK (tenant_id <> ''), namespace_uid text NOT NULL CHECK (namespace_uid <> ''),
        access_scopes text[] NOT NULL DEFAULT ARRAY['obs.read']::text[],
        valid_time tstzrange NOT NULL, source text NOT NULL, observed_at timestamptz NOT NULL DEFAULT now(),
        CHECK (NOT isempty(valid_time) AND lower(valid_time) IS NOT NULL AND isfinite(lower(valid_time)) AND lower_inc(valid_time) AND NOT upper_inc(valid_time)),
        EXCLUDE USING gist (cluster_uid WITH =, issuer WITH =, principal_sub WITH =, namespace_uid WITH =, valid_time WITH &&)
    );
    CREATE INDEX tenant_namespace_time ON tenant_bindings USING gist (namespace_uid, valid_time);
    CREATE TABLE gpu_allocations (
        allocation_id bigserial PRIMARY KEY, cluster_uid text NOT NULL REFERENCES clusters,
        gpu_uuid text NOT NULL, partition_id text NOT NULL DEFAULT '', mig_uuid text,
        pod_uid text NOT NULL, namespace_uid text NOT NULL, container_name text NOT NULL,
        resource_name text NOT NULL, workload_id text, run_id text,
        valid_time tstzrange NOT NULL, source text NOT NULL CHECK (source IN ('podresources', 'operator_verified')),
        observed_at timestamptz NOT NULL, evidence_ref text NOT NULL,
        CHECK (NOT isempty(valid_time) AND lower(valid_time) IS NOT NULL AND isfinite(lower(valid_time)) AND lower_inc(valid_time) AND NOT upper_inc(valid_time)),
        EXCLUDE USING gist (cluster_uid WITH =, gpu_uuid WITH =, partition_id WITH =, valid_time WITH &&)
    );
    CREATE INDEX allocation_namespace_time ON gpu_allocations USING gist (namespace_uid, valid_time);
    CREATE TABLE workload_status_history (
        sequence bigserial PRIMARY KEY, event_id text NOT NULL UNIQUE,
        cluster_uid text NOT NULL REFERENCES clusters, workload_id text NOT NULL REFERENCES workloads,
        run_id text NOT NULL REFERENCES workload_runs, namespace_uid text NOT NULL,
        status text NOT NULL, reason text, source text NOT NULL, source_uid text NOT NULL,
        resource_version text NOT NULL, source_timestamp timestamptz NOT NULL,
        observed_at timestamptz NOT NULL, quality jsonb NOT NULL DEFAULT '{}'
    );
    CREATE INDEX status_workload_time ON workload_status_history (workload_id, source_timestamp, sequence);
    CREATE TABLE workload_events (
        sequence bigserial PRIMARY KEY, event_id text NOT NULL UNIQUE,
        cluster_uid text NOT NULL REFERENCES clusters, namespace_uid text NOT NULL,
        source_uid text NOT NULL, involved_uid text NOT NULL, related_uid text,
        involved_kind text, reason text NOT NULL, event_type text NOT NULL, message text NOT NULL,
        count integer NOT NULL CHECK (count >= 1), resource_version text NOT NULL,
        source_timestamp timestamptz NOT NULL, observed_at timestamptz NOT NULL,
        first_timestamp timestamptz, last_timestamp timestamptz
    );
    CREATE INDEX event_object_time ON workload_events (cluster_uid, involved_uid, source_timestamp, sequence);
    CREATE TABLE metadata_consistency_findings (
        finding_id text PRIMARY KEY, cluster_uid text NOT NULL REFERENCES clusters,
        namespace_uid text, source_uid text, code text NOT NULL,
        observed_at timestamptz NOT NULL, details jsonb NOT NULL DEFAULT '{}', closed_at timestamptz
    );
    """)


def downgrade():
    # Explicit operator command only; the API never runs migrations or destructive DDL.
    op.execute("""
    DROP TABLE metadata_consistency_findings, workload_events, workload_status_history,
        gpu_allocations, tenant_bindings, workload_runs, workloads, resource_relations,
        resource_objects, source_checkpoints, clusters;
    """)
