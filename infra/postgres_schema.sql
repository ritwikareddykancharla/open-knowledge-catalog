-- Open Knowledge Catalog — Production PostgreSQL + pgvector Metadata & Knowledge Graph Schema
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS metadata_assets (
    asset_urn       TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    source_type     TEXT NOT NULL, -- postgresql | bigquery | snowflake | s3_parquet | google_drive
    schema_name     TEXT NOT NULL,
    asset_name      TEXT NOT NULL,
    trust_tier      TEXT NOT NULL DEFAULT 'VERIFIED',
    owner_team      TEXT NOT NULL,
    schema_hash     TEXT NOT NULL,
    version         INTEGER NOT NULL DEFAULT 1,
    row_count_est   BIGINT DEFAULT 0,
    sensitivity     TEXT NOT NULL DEFAULT 'INTERNAL',
    columns_json    JSONB NOT NULL,
    embedding       vector(768),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_assets_tenant ON metadata_assets (tenant_id, source_type);
CREATE INDEX IF NOT EXISTS idx_assets_hash   ON metadata_assets (tenant_id, schema_hash);

CREATE TABLE IF NOT EXISTS metadata_versions (
    version_id      BIGSERIAL PRIMARY KEY,
    asset_urn       TEXT NOT NULL REFERENCES metadata_assets(asset_urn),
    tenant_id       TEXT NOT NULL,
    version         INTEGER NOT NULL,
    schema_hash     TEXT NOT NULL,
    change_type     TEXT NOT NULL, -- INITIAL | RENAME_COLUMN | DROP_COLUMN | TYPE_DRIFT | ADD_COLUMN
    diff_json       JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS knowledge_graph_nodes (
    node_id         TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    node_type       TEXT NOT NULL, -- BusinessConcept | Metric | Dataset | Column | Owner | AIAgent
    label           TEXT NOT NULL,
    properties_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS knowledge_graph_edges (
    edge_id         BIGSERIAL PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    src_node        TEXT NOT NULL REFERENCES knowledge_graph_nodes(node_id),
    rel_type        TEXT NOT NULL, -- MAPS_TO | DERIVED_FROM | JOINABLE_ON | OWNED_BY | CONSUMED_BY | GOVERNED_BY
    dst_node        TEXT NOT NULL REFERENCES knowledge_graph_nodes(node_id),
    metadata_json   JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS governance_audit_log (
    audit_id        BIGSERIAL PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    principal       TEXT NOT NULL,
    action          TEXT NOT NULL,
    resource_urn    TEXT NOT NULL,
    decision        TEXT NOT NULL, -- ALLOW | MASKED | DENY
    policy_rule     TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
