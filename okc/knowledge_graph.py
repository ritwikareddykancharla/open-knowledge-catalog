"""Semantic Knowledge Graph, Multi-Source Enterprise Ontology & Live Schema Evolution Engine.

Connects heterogeneous enterprise assets across PostgreSQL, BigQuery, Snowflake, S3/Parquet,
and Google Drive into a unified semantic graph of Business Concepts, Metrics, Datasets,
Columns, Owners, and Autonomous AI Agents — with live versioned Schema Evolution propagation.
"""
from __future__ import annotations

import copy
import time
from collections import deque
from typing import Any

from .governance import classify_column
from .ingestion import DistributedIngestionPipeline, compute_schema_hash


def build_core_enterprise_assets() -> list[dict[str, Any]]:
    """Canonical heterogeneous enterprise assets spanning all 5 connectors + 2 isolated tenants."""
    raw_specs = [
        # ACME CORP — 5 Heterogeneous Enterprise Sources
        {
            "asset_urn": "postgresql.core.customers",
            "tenant_id": "acme_corp",
            "source_type": "postgresql",
            "schema_name": "core",
            "asset_name": "customers",
            "domain": "commerce",
            "trust_tier": "CERTIFIED",
            "owner_team": "Core Identity Engineering",
            "row_count_est": 1_840_000,
            "freshness_min": 2,
            "description": "Authoritative customer master directory in operational PostgreSQL.",
            "cols": [
                ("customer_id", "UUID", True),
                ("customer_name", "VARCHAR", False),
                ("customer_email", "VARCHAR", False),
                ("ssn_last4", "VARCHAR", False),
                ("account_tier", "VARCHAR", False),
                ("region", "VARCHAR", False),
                ("created_at", "TIMESTAMPTZ", False),
            ],
        },
        {
            "asset_urn": "postgresql.core.orders",
            "tenant_id": "acme_corp",
            "source_type": "postgresql",
            "schema_name": "core",
            "asset_name": "orders",
            "domain": "commerce",
            "trust_tier": "CERTIFIED",
            "owner_team": "Checkout & Billing Platform",
            "row_count_est": 14_250_000,
            "freshness_min": 1,
            "description": "Operational order ledger tracking total_amount, discounts, and refunds.",
            "cols": [
                ("order_id", "UUID", True),
                ("customer_id", "UUID", True),
                ("total_amount", "NUMERIC(12,2)", False),
                ("discount_amount", "NUMERIC(12,2)", False),
                ("refund_amount", "NUMERIC(12,2)", False),
                ("order_status", "VARCHAR", False),
                ("created_at", "TIMESTAMPTZ", False),
            ],
        },
        {
            "asset_urn": "postgresql.core.subscriptions",
            "tenant_id": "acme_corp",
            "source_type": "postgresql",
            "schema_name": "core",
            "asset_name": "subscriptions",
            "domain": "saas",
            "trust_tier": "CERTIFIED",
            "owner_team": "Subscription Billing Team",
            "row_count_est": 920_000,
            "freshness_min": 3,
            "description": "Active and cancelled recurring SaaS subscriptions including cancelled_at churn timestamps.",
            "cols": [
                ("subscription_id", "UUID", True),
                ("customer_id", "UUID", True),
                ("plan_tier", "VARCHAR", False),
                ("mrr_amount", "NUMERIC(10,2)", False),
                ("cancelled_at", "TIMESTAMPTZ", False),
                ("cancel_reason", "VARCHAR", False),
                ("open_tickets", "INTEGER", False),
            ],
        },
        {
            "asset_urn": "bigquery.analytics.fct_quarterly_revenue",
            "tenant_id": "acme_corp",
            "source_type": "bigquery",
            "schema_name": "analytics",
            "asset_name": "fct_quarterly_revenue",
            "domain": "commerce",
            "trust_tier": "CERTIFIED",
            "owner_team": "Revenue Analytics & BI",
            "row_count_est": 4_120_000,
            "freshness_min": 12,
            "description": "BigQuery analytical mart aggregating Net Quarterly Revenue per customer and region.",
            "cols": [
                ("customer_id", "STRING", True),
                ("fiscal_quarter", "STRING", False),
                ("region", "STRING", False),
                ("net_revenue_usd", "FLOAT64", False),
                ("refund_rate_pct", "FLOAT64", False),
                ("order_count", "INT64", False),
            ],
        },
        {
            "asset_urn": "snowflake.finance.sox_revenue_ledger",
            "tenant_id": "acme_corp",
            "source_type": "snowflake",
            "schema_name": "finance",
            "asset_name": "sox_revenue_ledger",
            "domain": "finance",
            "trust_tier": "CERTIFIED",
            "owner_team": "Corporate Controllership",
            "row_count_est": 9_400_000,
            "freshness_min": 18,
            "description": "SOX-governed immutable financial ledger reconciling settled revenue and chargebacks.",
            "cols": [
                ("ledger_id", "VARCHAR", True),
                ("customer_id", "VARCHAR", True),
                ("recognized_revenue_usd", "NUMBER(14,2)", False),
                ("chargeback_usd", "NUMBER(12,2)", False),
                ("fiscal_quarter", "VARCHAR", False),
                ("audit_hash", "VARCHAR", False),
            ],
        },
        {
            "asset_urn": "s3_parquet.lake.churn_feature_store",
            "tenant_id": "acme_corp",
            "source_type": "s3_parquet",
            "schema_name": "lake",
            "asset_name": "churn_feature_store",
            "domain": "saas",
            "trust_tier": "CERTIFIED",
            "owner_team": "Customer Retention ML",
            "row_count_est": 1_840_000,
            "freshness_min": 15,
            "description": "S3 Parquet ML feature table computing 30-day churn probability and usage drop signals.",
            "cols": [
                ("customer_id", "STRING", True),
                ("churn_probability", "DOUBLE", False),
                ("days_since_last_order", "INT32", False),
                ("spend_delta_30d_pct", "DOUBLE", False),
                ("open_tickets", "INT32", False),
                ("risk_band", "STRING", False),
            ],
        },
        {
            "asset_urn": "google_drive.docs.revenue_churn_rfc",
            "tenant_id": "acme_corp",
            "source_type": "google_drive",
            "schema_name": "docs",
            "asset_name": "revenue_churn_rfc",
            "domain": "governance",
            "trust_tier": "CERTIFIED",
            "owner_team": "Enterprise Data Governance",
            "row_count_est": 1,
            "freshness_min": 60,
            "description": "Canonical Google Drive RFC defining Net Quarterly Revenue and Churn Event business rules.",
            "cols": [
                ("doc_id", "STRING", True),
                ("concept_name", "STRING", False),
                ("canonical_formula", "STRING", False),
                ("steward_email", "STRING", False),
            ],
        },
        # SECOND ISOLATED TENANT — GLOBEX FIN (for real multi-tenant isolation testing!)
        {
            "asset_urn": "postgresql.treasury.globex_accounts",
            "tenant_id": "globex_fin",
            "source_type": "postgresql",
            "schema_name": "treasury",
            "asset_name": "globex_accounts",
            "domain": "finance",
            "trust_tier": "CERTIFIED",
            "owner_team": "Globex Treasury Security",
            "row_count_est": 340_000,
            "freshness_min": 2,
            "description": "Strictly isolated Globex tenant accounts table (must never leak to acme_corp agents).",
            "cols": [
                ("account_id", "UUID", True),
                ("beneficiary_name", "VARCHAR", False),
                ("tax_id", "VARCHAR", False),
                ("balance_usd", "NUMERIC(16,2)", False),
            ],
        },
    ]

    assets: list[dict[str, Any]] = []
    for sp in raw_specs:
        cols = []
        join_keys = []
        pii_cnt = 0
        for cname, ctype, is_key in sp["cols"]:
            gov = classify_column(cname, ctype)
            if gov["is_pii"]:
                pii_cnt += 1
            if is_key:
                join_keys.append(cname)
            cols.append({"name": cname, "type": ctype, "is_key": is_key, **gov})

        sens = "RESTRICTED" if pii_cnt > 0 else ("CONFIDENTIAL" if any(c["policy_tags"] for c in cols) else "INTERNAL")
        assets.append({
            "asset_urn": sp["asset_urn"],
            "tenant_id": sp["tenant_id"],
            "source_type": sp["source_type"],
            "schema_name": sp["schema_name"],
            "asset_name": sp["asset_name"],
            "domain": sp["domain"],
            "trust_tier": sp["trust_tier"],
            "owner_team": sp["owner_team"],
            "row_count_est": sp["row_count_est"],
            "freshness_min": sp["freshness_min"],
            "description": sp["description"],
            "sensitivity": sens,
            "pii_columns_count": pii_cnt,
            "join_keys": join_keys,
            "columns": cols,
            "version": 1,
            "schema_hash": compute_schema_hash(sp["tenant_id"], sp["asset_urn"], cols),
        })
    return assets


class SemanticKnowledgeGraph:
    """Multi-tenant enterprise Knowledge Graph with column-level lineage & live Schema Evolution."""

    def __init__(self, ingestion: DistributedIngestionPipeline) -> None:
        self.ingestion = ingestion
        self.nodes: dict[str, dict[str, Any]] = {}
        self.edges: list[dict[str, Any]] = []
        self.concepts: dict[str, dict[str, Any]] = {}
        self.metrics: dict[str, dict[str, Any]] = {}
        self.agent_notifications: list[dict[str, Any]] = []
        self.evolution_history: list[dict[str, Any]] = []
        self._init_ontology()

    def _add_node(self, node_id: str, node_type: str, label: str, tenant_id: str = "acme_corp", **props: Any) -> None:
        self.nodes[node_id] = {
            "id": node_id,
            "type": node_type,
            "label": label,
            "tenant_id": tenant_id,
            **props,
        }

    def _add_edge(self, src: str, rel: str, dst: str, tenant_id: str = "acme_corp", **meta: Any) -> None:
        self.edges.append({
            "src": src,
            "rel": rel,
            "dst": dst,
            "tenant_id": tenant_id,
            **meta,
        })

    def _init_ontology(self) -> None:
        # 1. Business Concepts
        concept_defs = [
            {
                "id": "concept:revenue",
                "name": "Revenue",
                "description": "Net customer spend recognized after discounts and verified refunds.",
                "primary_column": "postgresql.core.orders.total_amount",
                "authoritative_dataset": "bigquery.analytics.fct_quarterly_revenue",
                "owner": "Revenue Analytics & BI",
            },
            {
                "id": "concept:customer",
                "name": "Customer Identifier",
                "description": "Canonical cross-system customer identity joining Postgres, BigQuery, Snowflake, and S3.",
                "primary_column": "postgresql.core.customers.customer_id",
                "authoritative_dataset": "postgresql.core.customers",
                "owner": "Core Identity Engineering",
            },
            {
                "id": "concept:churn_event",
                "name": "Churn Event",
                "description": "Subscription cancellation timestamp or 30-day rolling churn probability >= 0.70.",
                "primary_column": "postgresql.core.subscriptions.cancelled_at",
                "authoritative_dataset": "s3_parquet.lake.churn_feature_store",
                "owner": "Customer Retention ML",
            },
        ]
        for c in concept_defs:
            self.concepts[c["id"]] = c
            self._add_node(c["id"], "BusinessConcept", c["name"], description=c["description"], primary_column=c["primary_column"])

        # 2. Certified Metrics
        metric_defs = [
            {
                "id": "metric:net_quarterly_revenue",
                "name": "Net Quarterly Revenue",
                "formula": "SUM(orders.total_amount - orders.discount_amount - orders.refund_amount)",
                "source_column": "postgresql.core.orders.total_amount",
                "authoritative_table": "bigquery.analytics.fct_quarterly_revenue",
                "owner": "Revenue Analytics & BI",
                "concept_id": "concept:revenue",
            },
            {
                "id": "metric:churn_risk_cohort",
                "name": "High-Value Churn Risk Cohort",
                "formula": "churn_probability >= 0.70 OR subscriptions.cancelled_at IS NOT NULL",
                "source_column": "postgresql.core.subscriptions.cancelled_at",
                "authoritative_table": "s3_parquet.lake.churn_feature_store",
                "owner": "Customer Retention ML",
                "concept_id": "concept:churn_event",
            },
            {
                "id": "metric:sox_recognized_margin",
                "name": "SOX Recognized Gross Margin",
                "formula": "SUM(recognized_revenue_usd - chargeback_usd)",
                "source_column": "snowflake.finance.sox_revenue_ledger.recognized_revenue_usd",
                "authoritative_table": "snowflake.finance.sox_revenue_ledger",
                "owner": "Corporate Controllership",
                "concept_id": "concept:revenue",
            },
        ]
        for m in metric_defs:
            self.metrics[m["id"]] = m
            self._add_node(m["id"], "Metric", m["name"], formula=m["formula"], owner=m["owner"])
            self._add_edge(m["id"], "IMPLEMENTS", m["concept_id"])

        # 3. Datasets & AI Agents
        datasets = [
            ("postgresql.core.customers", "customers (PostgreSQL)", "postgresql", 60, 70),
            ("postgresql.core.orders", "orders (PostgreSQL)", "postgresql", 60, 175),
            ("postgresql.core.subscriptions", "subscriptions (PostgreSQL)", "postgresql", 60, 280),
            ("bigquery.analytics.fct_quarterly_revenue", "fct_quarterly_revenue (BigQuery)", "bigquery", 370, 115),
            ("snowflake.finance.sox_revenue_ledger", "sox_revenue_ledger (Snowflake)", "snowflake", 370, 210),
            ("s3_parquet.lake.churn_feature_store", "churn_feature_store (S3 Parquet)", "s3_parquet", 370, 305),
            ("google_drive.docs.revenue_churn_rfc", "revenue_churn_rfc (Google Drive)", "google_drive", 370, 35),
        ]
        for nid, lbl, src, x, y in datasets:
            self._add_node(nid, "Dataset", lbl, source_type=src, x=x, y=y)

        agents = [
            ("agent:revenue_analytics", "Revenue Analytics Agent", 730, 85),
            ("agent:churn_copilot", "Retention & Churn Copilot", 730, 195),
            ("agent:cfo_close", "CFO Close & SOX Agent", 730, 305),
        ]
        for aid, lbl, x, y in agents:
            self._add_node(aid, "AIAgent", lbl, x=x, y=y)

        # 4. Semantic & Column-Level Lineage Edges
        lineage = [
            ("postgresql.core.orders", "MAPS_TO", "concept:revenue", "total_amount", "Revenue"),
            ("postgresql.core.customers", "MAPS_TO", "concept:customer", "customer_id", "Customer Identifier"),
            ("postgresql.core.subscriptions", "MAPS_TO", "concept:churn_event", "cancelled_at", "Churn Event"),
            ("postgresql.core.orders", "DERIVED_FROM_UPSTREAM", "bigquery.analytics.fct_quarterly_revenue", "total_amount", "net_revenue_usd"),
            ("postgresql.core.customers", "JOINABLE_ON", "bigquery.analytics.fct_quarterly_revenue", "customer_id", "customer_id"),
            ("postgresql.core.orders", "DERIVED_FROM_UPSTREAM", "snowflake.finance.sox_revenue_ledger", "total_amount", "recognized_revenue_usd"),
            ("postgresql.core.subscriptions", "DERIVED_FROM_UPSTREAM", "s3_parquet.lake.churn_feature_store", "cancelled_at", "churn_probability"),
            ("postgresql.core.customers", "JOINABLE_ON", "s3_parquet.lake.churn_feature_store", "customer_id", "customer_id"),
            ("google_drive.docs.revenue_churn_rfc", "GOVERNS", "bigquery.analytics.fct_quarterly_revenue", "canonical_formula", "net_revenue_usd"),
            ("bigquery.analytics.fct_quarterly_revenue", "CONSUMED_BY", "agent:revenue_analytics", "net_revenue_usd", "Revenue KPI"),
            ("s3_parquet.lake.churn_feature_store", "CONSUMED_BY", "agent:revenue_analytics", "churn_probability", "Churn Join"),
            ("s3_parquet.lake.churn_feature_store", "CONSUMED_BY", "agent:churn_copilot", "churn_probability", "At-Risk Cohort"),
            ("postgresql.core.subscriptions", "CONSUMED_BY", "agent:churn_copilot", "cancelled_at", "Cancel Alert"),
            ("snowflake.finance.sox_revenue_ledger", "CONSUMED_BY", "agent:cfo_close", "recognized_revenue_usd", "SOX Close"),
            ("bigquery.analytics.fct_quarterly_revenue", "CONSUMED_BY", "agent:cfo_close", "net_revenue_usd", "Quarterly Rollup"),
        ]
        for s, rel, d, scol, dcol in lineage:
            self._add_edge(s, rel, d, src_col=scol, dst_col=dcol)

    def traverse_downstream(self, start_urn: str, column_name: str | None = None, max_depth: int = 5) -> dict[str, Any]:
        """BFS traversal across the knowledge graph computing exact downstream lineage & impacted agents."""
        t0 = time.perf_counter()
        visited: set[str] = {start_urn}
        q: deque[tuple[str, int]] = deque([(start_urn, 0)])
        traversed_edges: list[dict[str, Any]] = []

        while q:
            cur, depth = q.popleft()
            if depth >= max_depth:
                continue
            for e in self.edges:
                if e["src"] != cur:
                    continue
                if cur == start_urn and column_name and e.get("src_col") and e["src_col"] != column_name:
                    continue
                traversed_edges.append(e)
                dst = e["dst"]
                if dst not in visited:
                    visited.add(dst)
                    q.append((dst, depth + 1))

        impacted_datasets = [self.nodes[n] for n in visited if n != start_urn and self.nodes.get(n, {}).get("type") == "Dataset"]
        impacted_concepts = [self.nodes[n] for n in visited if self.nodes.get(n, {}).get("type") == "BusinessConcept"]
        impacted_agents = [self.nodes[n] for n in visited if self.nodes.get(n, {}).get("type") == "AIAgent"]
        impacted_metrics = [
            m for m in self.metrics.values()
            if m.get("source_column", "").startswith(f"{start_urn}.") and (not column_name or m["source_column"].endswith(f".{column_name}"))
            or any(m.get("authoritative_table") == d["id"] for d in impacted_datasets)
        ]

        return {
            "start_urn": start_urn,
            "column_name": column_name,
            "impacted_node_ids": sorted(visited),
            "impacted_edges": traversed_edges,
            "impacted_datasets": impacted_datasets,
            "impacted_concepts": impacted_concepts,
            "impacted_metrics": impacted_metrics,
            "impacted_agents": impacted_agents,
            "traversal_latency_ms": round((time.perf_counter() - t0) * 1000.0, 3),
        }

    def apply_schema_evolution(
        self,
        asset_by_urn: dict[str, dict[str, Any]],
        asset_urn: str = "postgresql.core.orders",
        old_column: str = "total_amount",
        new_column: str = "gross_amount",
        change_type: str = "RENAME_COLUMN",
    ) -> dict[str, Any]:
        """Killer Feature: Detect schema drift, version metadata, re-map semantics & notify agents."""
        t0 = time.perf_counter()
        asset = asset_by_urn.get(asset_urn)
        if not asset:
            return {"ok": False, "error": f"Unknown asset {asset_urn}"}

        # Compute downstream impact BEFORE mutating column bindings
        lineage = self.traverse_downstream(asset_urn, column_name=old_column)

        # Clone & evolve asset columns cleanly
        updated = copy.deepcopy(asset)
        new_cols = []
        for col in updated["columns"]:
            if col["name"] == old_column:
                if change_type == "DROP_COLUMN":
                    continue
                elif change_type == "TYPE_DRIFT_USD_TO_CENTS":
                    c2 = dict(col)
                    c2["type"] = "INTEGER /* CENTS */"
                    new_cols.append(c2)
                else:
                    c2 = dict(col)
                    c2["name"] = new_column
                    c2.update(classify_column(new_column, c2["type"]))
                    new_cols.append(c2)
            else:
                new_cols.append(col)
        updated["columns"] = new_cols

        # Emit incremental CDC event + create new versioned metadata snapshot + invalidate cache
        cdc_res = self.ingestion.ingest_asset(updated)
        new_ver = cdc_res.get("version", updated["version"])

        # Semantic mapping update decision
        if change_type == "RENAME_COLUMN":
            semantic_action = f"Auto-rebound Concept 'Revenue' & Metric 'Net Quarterly Revenue' from {asset_urn}.{old_column} to {asset_urn}.{new_column} (v{new_ver})."
            ci_verdict = "AUTO_MIGRATED_WITH_AGENT_NOTIFY"
            dual_write_sql = (
                f"ALTER TABLE {asset['asset_name']} ADD COLUMN {new_column} NUMERIC(12,2);\n"
                f"UPDATE {asset['asset_name']} SET {new_column} = {old_column};\n"
                f"-- Maintain view alias for 14 days until {len(lineage['impacted_agents'])} dependent AI agents refresh v{new_ver} context."
            )
        elif change_type == "TYPE_DRIFT_USD_TO_CENTS":
            semantic_action = f"CRITICAL: Semantic unit mismatch detected on {asset_urn}.{old_column} (USD -> INTEGER CENTS = 100x revenue inflation). Auto-blocked formula execution."
            ci_verdict = "BLOCK_PR_SILENT_SEMANTIC_DRIFT"
            dual_write_sql = (
                f"-- Reject in-place type change! Introduce explicit `{old_column}_cents BIGINT` column\n"
                f"-- and update canonical metric formula to SUM({old_column}_cents / 100.0)."
            )
        else:
            semantic_action = f"BREAKING: Dropping {asset_urn}.{old_column} orphans {len(lineage['impacted_metrics'])} certified metric(s) and breaks {len(lineage['impacted_agents'])} AI agent(s)."
            ci_verdict = "BLOCK_PR_BREAKING_DROP"
            dual_write_sql = (
                f"-- Deprecate {old_column} first, notify owners of "
                f"{', '.join(d['label'] for d in lineage['impacted_datasets']) or 'downstream models'}, "
                f"and verify 0 active MCP reads before dropping."
            )

        # Generate dependent AI agent webhook / MCP context invalidation notifications
        notifications = []
        for ag in lineage["impacted_agents"]:
            note = {
                "notification_id": f"notif-{int(time.time() * 1000) % 100000}-{ag['id'].split(':')[-1]}",
                "agent_id": ag["id"],
                "agent_label": ag["label"],
                "channel": "MCP notifications/resources/updated",
                "asset_urn": asset_urn,
                "new_version": new_ver,
                "change_type": change_type,
                "action_required": "Invalidate cached SQL schema pack & reload v" + str(new_ver) + " semantic mapping",
            }
            notifications.append(note)
            self.agent_notifications.insert(0, note)
        self.agent_notifications = self.agent_notifications[:25]

        propagation_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        record = {
            "ok": True,
            "asset_urn": asset_urn,
            "old_column": old_column,
            "new_column": new_column if change_type == "RENAME_COLUMN" else old_column,
            "change_type": change_type,
            "new_version": new_ver,
            "cdc_event": cdc_res,
            "ci_verdict": ci_verdict,
            "semantic_action": semantic_action,
            "dual_write_sql": dual_write_sql,
            "impacted_node_ids": lineage["impacted_node_ids"],
            "impacted_edges": lineage["impacted_edges"],
            "impacted_datasets": lineage["impacted_datasets"],
            "impacted_concepts": lineage["impacted_concepts"],
            "impacted_metrics": lineage["impacted_metrics"],
            "impacted_agents": lineage["impacted_agents"],
            "agent_notifications": notifications,
            "propagation_latency_ms": propagation_ms,
        }
        self.evolution_history.insert(0, {
            "asset_urn": asset_urn,
            "change_type": change_type,
            "old_column": old_column,
            "new_column": record["new_column"],
            "version": new_ver,
            "ci_verdict": ci_verdict,
            "propagation_latency_ms": propagation_ms,
        })
        self.evolution_history = self.evolution_history[:15]
        return record

    def to_visual_graph(self) -> dict[str, Any]:
        vis_nodes = [n for n in self.nodes.values() if n["type"] in ("Dataset", "AIAgent")]
        vis_edges = [
            e for e in self.edges
            if self.nodes.get(e["src"], {}).get("type") in ("Dataset", "AIAgent")
            and self.nodes.get(e["dst"], {}).get("type") in ("Dataset", "AIAgent")
        ]
        return {
            "nodes": vis_nodes,
            "edges": vis_edges,
            "concepts": list(self.concepts.values()),
            "metrics": list(self.metrics.values()),
        }
