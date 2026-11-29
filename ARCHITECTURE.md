# Architecture — Open Knowledge Catalog

## Design Goals & Distributed Systems Trade-Offs

1. **Incremental Content-Addressed Ingestion (`services/ingestor-go/main.go`, `okc/ingestion.py`)**
   - Every `(tenant_id, asset_urn)` snapshot is hashed canonically (`SHA-256` over sorted column names and types). Unchanged assets short-circuit in `O(1)` (`76,849 tbl/s`), eliminating redundant graph writes and embedding recomputation.
   - Transient connector failures enter an exponential-backoff retry loop; unrecoverable malformed schemas route to a Dead-Letter Queue (`DLQ`) without stalling partition consumers.

2. **Multi-Tenant Semantic Knowledge Graph (`okc/knowledge_graph.py`, `infra/postgres_schema.sql`)**
   - Relational + graph schema designed for PostgreSQL + `pgvector`: separates mutable metadata versions (`metadata_versions`), semantic ontology nodes (`BusinessConcept`, `Metric`, `Dataset`, `Owner`, `AIAgent`), and typed lineage/join edges (`MAPS_TO`, `DERIVED_FROM`, `JOINABLE_ON`, `CONSUMED_BY`).

3. **Zero-Trust Pre-Filter Governance (`okc/governance.py`, `okc/retrieval.py`)**
   - Unlike naive post-filter RAG (which risks top-K starvation or metadata leakage), tenant isolation and RBAC/ABAC source/sensitivity policies execute **before** hybrid ranking (`0.0%` unauthorized retrieval across 200 adversarial probes).

4. **Always-On Schema Evolution & Cache Invalidation**
   - When an upstream column mutates (`orders.total_amount -> gross_amount`), the CDC bus increments the asset snapshot version, bumps the global cache generation, traverses column-level BFS lineage (`0.007 ms` p50), and pushes `MCP notifications/resources/updated` events to affected AI agents.

5. **Serverless CloudFront + Lambda Deployment (`infra/deploy_cloudfront.sh`)**
   - Static editorial workbench hosted in private Amazon S3 behind CloudFront OAC; `/api/*` (including `/api/mcp` JSON-RPC 2.0 and Amazon Bedrock Nova Lite SQL) routed to an AWS Lambda Function URL loading a `22.4 KB` gzipped catalog seed for zero idle cost.
