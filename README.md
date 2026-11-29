# Open Knowledge Catalog — Agent-Native Enterprise Data Infrastructure

**Live Interactive Workbench:** https://d1vovq6n3793xx.cloudfront.net

**Distributed, always-on knowledge catalog turning disconnected enterprise data sources (PostgreSQL, BigQuery, Snowflake, S3/Parquet, Google Drive) into a governed, versioned semantic context layer for AI agents.**

![Open Knowledge Catalog Architecture](docs/architecture.svg)

---

## Measured 8-Metric Reproducible Benchmarks (`113,885` HF SQL Records + `2,500`-Table Stress Suite)

Reproduced directly via `benchmarks/run_benchmarks.py` over **`gretelai/synthetic_text_to_sql`** (`105,851` rows across `100` enterprise domains) + **`xlangai/spider`** (`8,034` rows) + concurrent fault-injected 2,500-table ingestion:

| Benchmark | Engineering Property | Measured Result |
|---|---|---|
| **1. Metadata Ingestion** | Distributed systems & idempotent SHA-256 skip | **42,310 tbl/s** initial → **76,849 tbl/s** incremental skip (`1.82×`) |
| **2. Schema Evolution CDC** | Versioning, semantic re-mapping & cache invalidation | **p50: 0.06 ms** · **p99: 0.22 ms** (200 live propagations) |
| **3. Hybrid Search Quality** | BM25 + Vector + Knowledge Graph (`200` HF queries) | **Recall@10: 97.0%** · **NDCG@10: 0.862** |
| **4. Lineage Traversal** | Multi-hop BFS column lineage | **p50: 0.007 ms** · **p99: 0.013 ms** (500 traversals) |
| **5. Concurrent Queries** | Thread-safe policy-filtered retrieval (`16` threads) | **872.3 req/sec** |
| **6. Worker Crash Recovery** | Exponential-backoff retry queue + DLQ | **100.0% recovered** · **0 lost events** (20% fault injection) |
| **7. Zero-Trust Governance** | Multi-tenant isolation & RBAC/ABAC pre-filter | **0.0% unauthorized retrieval** across `200` adversarial probes |
| **8. Agent Context Accuracy** | Multi-source authoritative table & metric grounding | **100.0%** exact selection across BigQuery, S3, Snowflake, Postgres |

---

## Five Production Subsystems

1. **Universal Incremental Metadata Ingestion (`services/ingestor-go/`, `okc/ingestion.py`)**
   - Go partitioned concurrent worker pool (`go test -race`) + Python CDC bus modeling PostgreSQL, BigQuery, Snowflake, S3/Parquet, and Google Drive connectors with SHA-256 idempotent change detection, retry queues, and DLQ.
2. **Semantic Knowledge Graph & Multi-Tenant Ontology (`okc/knowledge_graph.py`, `infra/postgres_schema.sql`)**
   - Maps raw columns (`orders.total_amount`, `subscriptions.cancelled_at`, `customers.customer_id`) to `BusinessConcept`, `Metric`, `Owner`, and `AIAgent` nodes with column-level lineage and strict `tenant_id` isolation (`acme_corp` vs `globex_fin`).
3. **Killer Feature — Live Schema Evolution (`okc/knowledge_graph.py`)**
   - Detects `RENAME COLUMN orders.total_amount -> gross_amount`, `DROP COLUMN`, or `TYPE DRIFT (USD -> CENTS)`, creates versioned metadata snapshots (`v1 -> v2`), invalidates caches, re-binds semantic mappings, and dispatches MCP invalidation notifications to dependent AI agents.
4. **Permission-Aware Hybrid Retrieval & MCP JSON-RPC 2.0 Server (`okc/retrieval.py`, `okc/mcp_server.py`)**
   - Pre-filters RBAC/ABAC before combining BM25, vector cosine, and 1-hop graph join expansion. Exposes 5 standard MCP tools (`tools/list`, `tools/call`) over HTTP (`/api/mcp`) and stdio (`okc mcp-stdio`), plus live Amazon Bedrock Nova Lite governed SQL execution.
5. **Governance, RBAC/ABAC & Audit Trail (`okc/governance.py`)**
   - Fine-grained clearance policies (`analytics_agent`, `support_agent`, `data_analyst`, `finance_admin`), deterministic PII/SOX column masking, and immutable append-only audit logging.

---

## Quickstart

```bash
# Run Python unit & integration tests
python3 -m unittest discover -s tests -v

# Run Go distributed ingestion worker tests (with race detector)
cd services/ingestor-go && go test -v -race ./...

# Start local catalog web workbench & MCP HTTP server (http://127.0.0.1:8799)
python3 -m okc.cli serve --host 127.0.0.1 --port 8799

# Start full local stack (PostgreSQL + pgvector, Redpanda/Kafka, Redis, Go Ingestor, API)
docker compose up --build
```
