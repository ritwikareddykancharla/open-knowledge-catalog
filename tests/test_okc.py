"""Comprehensive unit & integration test suite for Open Knowledge Catalog."""
from __future__ import annotations

import json
import os
import unittest

os.environ["OKC_DISABLE_BEDROCK"] = "1"

from okc.governance import PolicyEngine, classify_column
from okc.ingestion import DistributedIngestionPipeline
from okc.knowledge_graph import SemanticKnowledgeGraph, build_core_enterprise_assets
from okc.server import handle_api_request, lambda_handler


class TestOpenKnowledgeCatalog(unittest.TestCase):
    def test_idempotent_ingestion_and_retry_recovery(self) -> None:
        ing = DistributedIngestionPipeline(num_partitions=4, max_retries=2)
        asset = build_core_enterprise_assets()[0]
        r1 = ing.ingest_asset(asset, simulate_transient_failure=True)
        self.assertEqual(r1["status"], "INITIAL_DISCOVERY")
        self.assertEqual(ing.stats["recovered_from_retry"], 1)

        r2 = ing.ingest_asset(asset)
        self.assertEqual(r2["status"], "SKIPPED_UNCHANGED")

        r3 = ing.ingest_asset(asset, permanent_failure=True)
        self.assertEqual(r3["status"], "DEAD_LETTERED")
        self.assertEqual(ing.stats["dlq_count"], 1)

    def test_multi_tenant_isolation_and_rbac_blocking(self) -> None:
        st, resp = handle_api_request(
            "POST",
            "/api/retrieve",
            {"query": "globex_accounts treasury balance", "principal": "finance_admin", "tenant_id": "acme_corp", "top_k": 10},
        )
        self.assertEqual(st, 200)
        self.assertTrue(all(a["tenant_id"] == "acme_corp" for a in resp["assets"]))

        st2, resp2 = handle_api_request(
            "POST",
            "/api/retrieve",
            {"query": "sox_revenue_ledger snowflake", "principal": "support_agent", "tenant_id": "acme_corp", "top_k": 10},
        )
        self.assertEqual(st2, 200)
        self.assertTrue(all(a["source_type"] != "snowflake" for a in resp2["assets"]))

    def test_schema_evolution_rename_and_agent_notifications(self) -> None:
        st, res = handle_api_request(
            "POST",
            "/api/schema/evolve",
            {
                "asset_urn": "postgresql.core.orders",
                "old_column": "total_amount",
                "new_column": "gross_amount",
                "change_type": "RENAME_COLUMN",
            },
        )
        self.assertEqual(st, 200)
        self.assertTrue(res["ok"])
        self.assertEqual(res["ci_verdict"], "AUTO_MIGRATED_WITH_AGENT_NOTIFY")
        self.assertGreaterEqual(len(res["agent_notifications"]), 2)
        self.assertGreaterEqual(res["new_version"], 2)

    def test_mcp_jsonrpc_server_and_governed_sql(self) -> None:
        st, tools_resp = handle_api_request("POST", "/api/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        self.assertEqual(st, 200)
        self.assertEqual(len(tools_resp["result"]["tools"]), 5)

        st2, sql_resp = handle_api_request(
            "POST",
            "/api/sql/ask",
            {
                "question": "Which customers generated the highest revenue last quarter and are at risk of churning?",
                "principal": "analytics_agent",
                "tenant_id": "acme_corp",
                "use_bedrock": False,
            },
        )
        self.assertEqual(st2, 200)
        self.assertTrue(sql_resp["execution"]["ok"])
        self.assertEqual(sql_resp["execution"]["rows"][0]["ssn_last4"], "[REDACTED_PII]")

        ev = {"requestContext": {"http": {"method": "GET"}}, "rawPath": "/api/health"}
        lam = lambda_handler(ev)
        self.assertEqual(lam["statusCode"], 200)
        self.assertEqual(json.loads(lam["body"])["status"], "ok")


if __name__ == "__main__":
    unittest.main()
