"""Open Knowledge Catalog HTTP Server & Serverless AWS Lambda Origin Handler."""
from __future__ import annotations

import base64
import gzip
import json
import mimetypes
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .governance import PRINCIPAL_POLICIES, PolicyEngine
from .ingestion import DistributedIngestionPipeline
from .knowledge_graph import SemanticKnowledgeGraph, build_core_enterprise_assets
from .mcp_server import MCPCatalogServer, MCP_TOOL_SPECS, compile_and_execute_nl_sql, execute_governed_sql
from .retrieval import HybridKnowledgeRetriever

PKG_DIR = Path(__file__).resolve().parent
REPO_ROOT = PKG_DIR.parent
WEB_DIR = REPO_ROOT / "web"
SEED_GZ = PKG_DIR / "data" / "okc_seed.json.gz"
BENCH_JSON = REPO_ROOT / "benchmarks" / "latest_results.json"

_RUNTIME: dict[str, Any] = {}


def get_runtime() -> dict[str, Any]:
    if "retriever" in _RUNTIME:
        return _RUNTIME

    seed: dict[str, Any] = {}
    if SEED_GZ.exists():
        with gzip.open(SEED_GZ, "rt", encoding="utf-8") as fh:
            seed = json.load(fh)
    elif BENCH_JSON.exists():
        seed = json.loads(BENCH_JSON.read_text(encoding="utf-8"))

    ingestion = DistributedIngestionPipeline(num_partitions=8, max_retries=3)
    policy = PolicyEngine()
    graph = SemanticKnowledgeGraph(ingestion=ingestion)

    core_assets = build_core_enterprise_assets()
    seen = {a["asset_urn"] for a in core_assets}
    extra_assets = [a for a in seed.get("catalog_assets", []) if a.get("asset_urn") not in seen]
    all_assets = core_assets + extra_assets

    # Register initial v1 snapshots for core enterprise assets
    for ca in core_assets:
        ingestion.ingest_asset(ca)

    retriever = HybridKnowledgeRetriever(assets=all_assets, graph=graph, policy=policy)
    mcp = MCPCatalogServer(retriever=retriever, graph=graph, policy=policy)

    _RUNTIME.update({
        "seed": seed,
        "ingestion": ingestion,
        "policy": policy,
        "graph": graph,
        "retriever": retriever,
        "mcp": mcp,
        "assets": all_assets,
    })
    return _RUNTIME


def handle_api_request(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    rt = get_runtime()
    seed = rt["seed"]
    payload = body or {}
    clean = path.rstrip("/") or "/"

    if method == "OPTIONS":
        return 204, {}

    if method == "GET" and clean == "/api/health":
        return 200, {
            "status": "ok",
            "service": "open-knowledge-catalog",
            "version": "1.0.0",
            "indexed_assets": len(rt["assets"]),
            "mcp_tools": [t["name"] for t in MCP_TOOL_SPECS],
        }

    if method == "GET" and clean == "/api/overview":
        return 200, {
            "service": "Open Knowledge Catalog",
            "datasets": seed.get("datasets", {}),
            "benchmarks": seed.get("benchmarks", {}),
            "ablation": seed.get("ablation", []),
            "source_distribution": seed.get("source_distribution", []),
            "pii_breakdown": seed.get("pii_breakdown", []),
            "graph": rt["graph"].to_visual_graph(),
            "principals": [
                {"id": pid, "label": p["label"], "clearance": p["clearance"], "policy_rule": p["policy_rule"]}
                for pid, p in PRINCIPAL_POLICIES.items()
            ],
            "mcp_tools": MCP_TOOL_SPECS,
            "recent_events": rt["ingestion"].get_recent_events(12),
            "audit_log": rt["policy"].get_audit_log(limit=15),
        }

    if method == "POST" and clean == "/api/retrieve":
        return 200, rt["retriever"].retrieve(
            query=str(payload.get("query", "Which customers generated the highest revenue last quarter, and which ones are at risk of churning?")),
            principal=str(payload.get("principal", "analytics_agent")),
            tenant_id=str(payload.get("tenant_id", "acme_corp")),
            top_k=max(1, min(10, int(payload.get("top_k", 5)))),
            mode=str(payload.get("mode", "hybrid_graph")),
        )

    if method == "POST" and clean == "/api/schema/evolve":
        return 200, rt["graph"].apply_schema_evolution(
            asset_by_urn=rt["retriever"].asset_by_urn,
            asset_urn=str(payload.get("asset_urn", "postgresql.core.orders")),
            old_column=str(payload.get("old_column", "total_amount")),
            new_column=str(payload.get("new_column", "gross_amount")),
            change_type=str(payload.get("change_type", "RENAME_COLUMN")),
        )

    if method == "POST" and clean == "/api/sql/ask":
        return 200, compile_and_execute_nl_sql(
            question=str(payload.get("question", "Which customers generated the highest revenue last quarter, and which ones are at risk of churning?")),
            principal=str(payload.get("principal", "analytics_agent")),
            tenant_id=str(payload.get("tenant_id", "acme_corp")),
            retriever=rt["retriever"],
            policy=rt["policy"],
            use_bedrock=bool(payload.get("use_bedrock", True)),
        )

    if method == "POST" and clean == "/api/sql/execute":
        return 200, execute_governed_sql(
            sql=str(payload.get("sql", "")),
            principal=str(payload.get("principal", "analytics_agent")),
            tenant_id=str(payload.get("tenant_id", "acme_corp")),
            policy=rt["policy"],
        )

    if method == "POST" and clean == "/api/mcp":
        return 200, rt["mcp"].handle_jsonrpc(payload)

    if method == "GET" and clean == "/api/audit":
        return 200, {
            "audit_log": rt["policy"].get_audit_log(limit=30),
            "cdc_events": rt["ingestion"].get_recent_events(20),
            "agent_notifications": rt["graph"].agent_notifications[:15],
            "evolution_history": rt["graph"].evolution_history[:10],
        }

    return 404, {"error": f"Unknown route: {method} {clean}"}


def lambda_handler(event: dict[str, Any], _context: Any = None) -> dict[str, Any]:
    req_ctx = event.get("requestContext", {})
    http_info = req_ctx.get("http", {})
    method = str(http_info.get("method") or event.get("httpMethod") or "GET").upper()
    raw_path = str(event.get("rawPath") or event.get("path") or "/api/health")

    if method == "OPTIONS":
        return {
            "statusCode": 204,
            "headers": {
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
                "Access-Control-Allow-Headers": "Content-Type",
            },
            "body": "",
        }

    raw_body = event.get("body") or ""
    if event.get("isBase64Encoded") and raw_body:
        raw_body = base64.b64decode(raw_body).decode("utf-8", errors="replace")
    parsed: dict[str, Any] = {}
    if raw_body:
        try:
            parsed = json.loads(raw_body)
        except Exception:
            parsed = {}

    status, resp = handle_api_request(method, raw_path, parsed)
    return {
        "statusCode": status,
        "headers": {
            "Content-Type": "application/json; charset=utf-8",
            "Cache-Control": "no-store",
            "Access-Control-Allow-Origin": "*",
        },
        "body": json.dumps(resp),
    }


class OKCHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, data: dict[str, Any]) -> None:
        raw = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(raw)

    def _serve_static(self, req_path: str) -> None:
        rel = "index.html" if req_path in ("/", "") else req_path.lstrip("/")
        target = (WEB_DIR / rel).resolve()
        if not str(target).startswith(str(WEB_DIR.resolve())) or not target.is_file():
            self.send_error(404, "Not Found")
            return
        mime, _ = mimetypes.guess_type(str(target))
        data = target.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", mime or "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path.startswith("/api/"):
            st, resp = handle_api_request("GET", parsed.path)
            self._send_json(st, resp)
            return
        self._serve_static(parsed.path)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0") or 0)
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception:
            body = {}
        st, resp = handle_api_request("POST", parsed.path, body)
        self._send_json(st, resp)


def run_server(host: str = "127.0.0.1", port: int = 8799) -> None:
    get_runtime()
    srv = ThreadingHTTPServer((host, port), OKCHandler)
    print(f"Open Knowledge Catalog running at http://{host}:{port}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
