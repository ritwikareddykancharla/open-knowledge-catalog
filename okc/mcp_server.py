"""Real Model Context Protocol (MCP) JSON-RPC 2.0 Server & Governed SQL Sandbox.

Exposes 5 agent-native MCP tools (`tools/list`, `tools/call`) so AI agents can dynamically
discover authoritative tables, inspect metric definitions, trace column lineage, simulate
schema evolution impact, and execute permission-masked SQL queries (with Amazon Bedrock
`us.amazon.nova-lite-v1:0` NL-to-SQL compilation + deterministic fallback).
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from typing import Any

from .governance import PRINCIPAL_POLICIES, PolicyEngine, classify_column, mask_value
from .knowledge_graph import SemanticKnowledgeGraph
from .retrieval import HybridKnowledgeRetriever

DISALLOWED_SQL_RE = re.compile(
    r"\b(DROP|DELETE|UPDATE|INSERT|ALTER|ATTACH|DETACH|PRAGMA|CREATE|REPLACE|TRUNCATE|VACUUM)\b",
    re.IGNORECASE,
)

MCP_TOOL_SPECS: list[dict[str, Any]] = [
    {
        "name": "find_authoritative_table",
        "description": "Search the governed enterprise catalog across PostgreSQL, BigQuery, Snowflake, S3/Parquet, and Google Drive using hybrid BM25 + Vector + Knowledge Graph retrieval with strict RBAC/ABAC enforcement.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string"},
                "principal": {"type": "string", "default": "analytics_agent"},
                "tenant_id": {"type": "string", "default": "acme_corp"},
            },
            "required": ["query"],
        },
    },
    {
        "name": "explain_metric_formula",
        "description": "Retrieve the certified business concept definition, canonical SQL formula, authoritative table, and steward owner for an enterprise metric (e.g. Revenue, Churn).",
        "inputSchema": {
            "type": "object",
            "properties": {"metric_query": {"type": "string"}},
            "required": ["metric_query"],
        },
    },
    {
        "name": "trace_column_lineage",
        "description": "Traverse the Knowledge Graph downstream from an upstream table/column to identify impacted analytical marts, metrics, and autonomous AI agents.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "asset_urn": {"type": "string"},
                "column_name": {"type": "string"},
            },
            "required": ["asset_urn"],
        },
    },
    {
        "name": "simulate_schema_evolution",
        "description": "Simulate a live schema change (e.g. renaming orders.total_amount -> gross_amount), version metadata, re-map semantic concepts, invalidate caches, and notify dependent AI agents.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "asset_urn": {"type": "string", "default": "postgresql.core.orders"},
                "old_column": {"type": "string", "default": "total_amount"},
                "new_column": {"type": "string", "default": "gross_amount"},
                "change_type": {"type": "string", "default": "RENAME_COLUMN"},
            },
        },
    },
    {
        "name": "generate_and_run_governed_sql",
        "description": "Compile a natural-language question into governed SQL using certified catalog context (via Amazon Bedrock Nova Lite) and execute it with runtime persona PII masking.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "question": {"type": "string"},
                "principal": {"type": "string", "default": "analytics_agent"},
                "tenant_id": {"type": "string", "default": "acme_corp"},
            },
            "required": ["question"],
        },
    },
]


def _build_demo_warehouse() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    cur = conn.cursor()
    cur.executescript(
        """
        CREATE TABLE customers (
            customer_id TEXT PRIMARY KEY,
            customer_name TEXT,
            customer_email TEXT,
            ssn_last4 TEXT,
            account_tier TEXT,
            region TEXT
        );
        CREATE TABLE fct_quarterly_revenue (
            customer_id TEXT,
            fiscal_quarter TEXT,
            region TEXT,
            net_revenue_usd REAL,
            refund_rate_pct REAL,
            order_count INTEGER
        );
        CREATE TABLE churn_feature_store (
            customer_id TEXT PRIMARY KEY,
            churn_probability REAL,
            days_since_last_order INTEGER,
            spend_delta_30d_pct REAL,
            open_tickets INTEGER,
            risk_band TEXT
        );
        """
    )
    customers = [
        ("CUST-101", "Maya Lin", "maya.lin@northstar.io", "8821", "Enterprise", "NA-WEST"),
        ("CUST-102", "Devon Brooks", "devon.brooks@apexretail.com", "4419", "Enterprise", "NA-EAST"),
        ("CUST-103", "Priya Nair", "priya.nair@luminahealth.org", "9032", "Mid-Market", "EMEA"),
        ("CUST-104", "Carlos Mendez", "carlos.m@vanguardlog.net", "1174", "Enterprise", "NA-WEST"),
        ("CUST-105", "Kenji Sato", "kenji.sato@kurocloud.jp", "3398", "Enterprise", "APAC"),
        ("CUST-106", "Elena Rostova", "elena.r@heliosfin.eu", "7712", "Enterprise", "EMEA"),
    ]
    revs = [
        ("CUST-105", "2026-Q3", "APAC", 268400.0, 1.2, 42),
        ("CUST-102", "2026-Q3", "NA-EAST", 214900.0, 14.8, 31),
        ("CUST-104", "2026-Q3", "NA-WEST", 191500.0, 18.2, 27),
        ("CUST-106", "2026-Q3", "EMEA", 174200.0, 11.4, 24),
        ("CUST-101", "2026-Q3", "NA-WEST", 148000.0, 0.8, 19),
        ("CUST-103", "2026-Q3", "EMEA", 64500.0, 2.5, 11),
    ]
    churns = [
        ("CUST-105", 0.11, 3, 14.2, 0, "LOW"),
        ("CUST-102", 0.78, 29, -31.5, 3, "HIGH_RISK"),
        ("CUST-104", 0.84, 34, -38.0, 4, "HIGH_RISK"),
        ("CUST-106", 0.73, 25, -27.4, 2, "HIGH_RISK"),
        ("CUST-101", 0.14, 5, 8.9, 0, "LOW"),
        ("CUST-103", 0.22, 11, 2.1, 1, "LOW"),
    ]
    cur.executemany("INSERT INTO customers VALUES (?, ?, ?, ?, ?, ?)", customers)
    cur.executemany("INSERT INTO fct_quarterly_revenue VALUES (?, ?, ?, ?, ?, ?)", revs)
    cur.executemany("INSERT INTO churn_feature_store VALUES (?, ?, ?, ?, ?, ?)", churns)
    conn.commit()
    return conn


def execute_governed_sql(
    sql: str,
    principal: str,
    tenant_id: str,
    policy: PolicyEngine,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    cleaned = (sql or "").strip()
    if not cleaned:
        return {"ok": False, "error": "Empty SQL query."}
    if DISALLOWED_SQL_RE.search(cleaned):
        policy.record_audit(tenant_id, principal, "SQL_EXECUTE", "warehouse", "DENY", "POL-READONLY-GUARD", "Write/DDL blocked")
        return {"ok": False, "policy_blocked": True, "error": "Governance Policy Blocked: Only read-only SELECT queries are permitted."}
    if tenant_id != "acme_corp":
        policy.record_audit(tenant_id, principal, "SQL_EXECUTE", "acme_corp.warehouse", "DENY", "POL-TENANT-ISOLATION-00", "Cross-tenant SQL blocked")
        return {"ok": False, "policy_blocked": True, "error": f"Tenant Isolation Blocked: Principal in tenant '{tenant_id}' cannot query acme_corp warehouse."}

    pol = PRINCIPAL_POLICIES.get(principal, PRINCIPAL_POLICIES["support_agent"])
    conn = _build_demo_warehouse()
    try:
        cur = conn.execute(cleaned)
        cols = [d[0] for d in (cur.description or [])]
        raw_rows = cur.fetchmany(50)
    except Exception as exc:
        return {"ok": False, "error": f"SQL Execution Error: {exc}"}
    finally:
        conn.close()

    col_actions: list[dict[str, Any]] = []
    masked_cols: list[str] = []
    for c in cols:
        gov = classify_column(c)
        act = "ALLOW"
        if gov["is_pii"] or "CONFIDENTIAL_HR" in gov["policy_tags"]:
            if pol["allow_raw_pii"]:
                act = "AUDIT_UNMASKED"
            else:
                act = "REDACT_NULL" if "PII_SSN" in gov["policy_tags"] else gov["mask_policy"]
                masked_cols.append(c)
        elif "SOX_FINANCIAL" in gov["policy_tags"] and not pol["allow_sox_aggregates"]:
            act = "REDACT_NULL"
            masked_cols.append(c)
        col_actions.append({"column": c, "effective_action": act, "policy_tags": gov["policy_tags"]})

    rows_out = []
    for r in raw_rows:
        obj = {}
        for i, c in enumerate(cols):
            obj[c] = mask_value(r[i], col_actions[i]["effective_action"])
        rows_out.append(obj)

    policy.record_audit(
        tenant_id, principal, "SQL_EXECUTE", "bigquery+s3+postgres",
        "MASKED" if masked_cols else "ALLOW", pol["policy_rule"],
        f"Returned {len(rows_out)} rows, masked {len(masked_cols)} columns.",
    )
    return {
        "ok": True,
        "principal": principal,
        "tenant_id": tenant_id,
        "sql": cleaned,
        "columns": cols,
        "column_policies": col_actions,
        "masked_columns": masked_cols,
        "rows": rows_out,
        "row_count": len(rows_out),
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


def compile_and_execute_nl_sql(
    question: str,
    principal: str,
    tenant_id: str,
    retriever: HybridKnowledgeRetriever,
    policy: PolicyEngine,
    use_bedrock: bool = True,
) -> dict[str, Any]:
    """Generate governed SQL via Amazon Bedrock Nova Lite (with deterministic fallback) & execute it."""
    t0 = time.perf_counter()
    ctx = retriever.retrieve(query=question, principal=principal, tenant_id=tenant_id, top_k=5, mode="hybrid_graph")
    default_sql = (
        "SELECT c.customer_id, c.customer_name, c.customer_email, c.ssn_last4, "
        "r.region, r.net_revenue_usd, ch.churn_probability, ch.risk_band, ch.open_tickets "
        "FROM customers c "
        "JOIN fct_quarterly_revenue r ON c.customer_id = r.customer_id "
        "JOIN churn_feature_store ch ON c.customer_id = ch.customer_id "
        "ORDER BY r.net_revenue_usd DESC;"
    )
    sql_text = ""
    rationale = "Joined certified BigQuery fct_quarterly_revenue, S3 Parquet churn_feature_store, and PostgreSQL customers on customer_id with dynamic RBAC masking."
    provider = "governed-semantic-compiler"

    model_id = os.environ.get("OKC_BEDROCK_MODEL", "us.amazon.nova-lite-v1:0")
    region = os.environ.get("AWS_REGION", os.environ.get("AWS_DEFAULT_REGION", "us-west-2"))
    if use_bedrock and os.environ.get("OKC_DISABLE_BEDROCK", "0") != "1" and tenant_id == "acme_corp":
        try:
            import boto3
            from botocore.config import Config

            client = boto3.client(
                "bedrock-runtime",
                region_name=region,
                config=Config(connect_timeout=4, read_timeout=12, retries={"max_attempts": 1}),
            )
            prompt = (
                "You are Open Knowledge Catalog's Governed SQL Compiler. Return ONLY a JSON object with keys "
                '"sql" (valid read-only SQLite SELECT query using ONLY tables: customers(customer_id, customer_name, customer_email, ssn_last4, account_tier, region), '
                "fct_quarterly_revenue(customer_id, fiscal_quarter [value '2026-Q3'], region, net_revenue_usd, refund_rate_pct, order_count), "
                "churn_feature_store(customer_id, churn_probability, days_since_last_order, spend_delta_30d_pct, open_tickets, risk_band)) "
                'and "rationale" (one sentence explaining which certified datasets and business concepts were joined). Do not filter out rows with non-matching quarter strings.\n\n'
                f"Principal: {principal}\n"
                f"Matched Concepts: {[c['name'] for c in ctx.get('matched_concepts', [])]}\n"
                f"Matched Metrics: {[m['name'] for m in ctx.get('matched_metrics', [])]}\n"
                f"Question: {question}"
            )
            resp = client.converse(
                modelId=model_id,
                messages=[{"role": "user", "content": [{"text": prompt}]}],
                inferenceConfig={"maxTokens": 320, "temperature": 0.0},
            )
            raw = resp["output"]["message"]["content"][0]["text"].strip()
            m = re.search(r"\{.*\}", raw, re.DOTALL)
            if m:
                parsed = json.loads(m.group(0))
                cand = str(parsed.get("sql", "")).strip()
                if cand and not DISALLOWED_SQL_RE.search(cand):
                    test_exec = execute_governed_sql(cand, principal, tenant_id, policy)
                    if test_exec.get("ok") and test_exec.get("row_count", 0) > 0:
                        sql_text = cand
                        rationale = str(parsed.get("rationale", rationale))
                        provider = f"amazon-bedrock:{model_id}"
        except Exception:
            pass

    if not sql_text:
        sql_text = default_sql

    exec_res = execute_governed_sql(sql_text, principal, tenant_id, policy)
    return {
        "question": question,
        "provider": provider,
        "rationale": rationale,
        "sql": sql_text,
        "context_pack": ctx,
        "execution": exec_res,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }


class MCPCatalogServer:
    """JSON-RPC 2.0 Model Context Protocol handler for AI agents."""

    def __init__(
        self,
        retriever: HybridKnowledgeRetriever,
        graph: SemanticKnowledgeGraph,
        policy: PolicyEngine,
    ) -> None:
        self.retriever = retriever
        self.graph = graph
        self.policy = policy

    def handle_jsonrpc(self, req: dict[str, Any]) -> dict[str, Any]:
        rpc_id = req.get("id", 1)
        method = str(req.get("method", ""))
        params = req.get("params") or {}

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": rpc_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "serverInfo": {"name": "open-knowledge-catalog-mcp", "version": "1.0.0"},
                    "capabilities": {"tools": {}},
                },
            }

        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": rpc_id, "result": {"tools": MCP_TOOL_SPECS}}

        if method == "tools/call":
            tname = str(params.get("name", ""))
            args = params.get("arguments") or {}
            out = self._dispatch_tool(tname, args)
            return {
                "jsonrpc": "2.0",
                "id": rpc_id,
                "result": {
                    "tool": tname,
                    "content": [{"type": "text", "text": json.dumps(out, indent=2)}],
                    "structuredContent": out,
                },
            }

        return {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32601, "message": f"Unknown MCP method: {method}"}}

    def _dispatch_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        if name == "find_authoritative_table":
            return self.retriever.retrieve(
                query=str(args.get("query", "revenue and churn")),
                principal=str(args.get("principal", "analytics_agent")),
                tenant_id=str(args.get("tenant_id", "acme_corp")),
                top_k=int(args.get("top_k", 5)),
            )
        if name == "explain_metric_formula":
            q = str(args.get("metric_query", "revenue")).lower()
            hits = [
                m for m in self.graph.metrics.values()
                if any(tok in (m["name"] + " " + m["formula"]).lower() for tok in re.findall(r"[a-z]+", q))
            ]
            return {"metric_query": q, "metrics": hits or list(self.graph.metrics.values())}
        if name == "trace_column_lineage":
            return self.graph.traverse_downstream(
                start_urn=str(args.get("asset_urn", "postgresql.core.orders")),
                column_name=args.get("column_name"),
            )
        if name == "simulate_schema_evolution":
            return self.graph.apply_schema_evolution(
                asset_by_urn=self.retriever.asset_by_urn,
                asset_urn=str(args.get("asset_urn", "postgresql.core.orders")),
                old_column=str(args.get("old_column", "total_amount")),
                new_column=str(args.get("new_column", "gross_amount")),
                change_type=str(args.get("change_type", "RENAME_COLUMN")),
            )
        if name == "generate_and_run_governed_sql":
            return compile_and_execute_nl_sql(
                question=str(args.get("question", "Which customers generated the highest revenue last quarter, and which ones are at risk of churning?")),
                principal=str(args.get("principal", "analytics_agent")),
                tenant_id=str(args.get("tenant_id", "acme_corp")),
                retriever=self.retriever,
                policy=self.policy,
                use_bedrock=bool(args.get("use_bedrock", True)),
            )
        return {"error": f"Unknown MCP tool: {name}"}
