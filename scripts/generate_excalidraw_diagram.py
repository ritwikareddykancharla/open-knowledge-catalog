"""Generate clean AegisOps-styled Excalidraw architecture diagram (.svg + .excalidraw) for Open Knowledge Catalog."""
from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCS_DIR = REPO_ROOT / "docs"
WEB_DIR = REPO_ROOT / "web"

BOXES: list[dict[str, Any]] = [
    {"id": "src", "x": 36, "y": 115, "w": 236, "h": 116, "fill": "#FDECE6", "stroke": "#D94E1F",
     "title": "Heterogeneous Data Sources", "sub": "PostgreSQL (orders, customers)\nBigQuery (fct_quarterly_revenue)\nSnowflake (sox_revenue_ledger)\nS3/Parquet + Google Drive RFCs"},
    {"id": "hf", "x": 36, "y": 262, "w": 236, "h": 95, "fill": "#FAF7F2", "stroke": "#18181B",
     "title": "113,885-Row HF Benchmark", "sub": "gretelai/text_to_sql (105,851)\nxlangai/spider (8,034 rows)\n2,500-table scale stress suite"},

    {"id": "ing", "x": 340, "y": 115, "w": 264, "h": 116, "fill": "#FEF3C7", "stroke": "#D97706",
     "title": "Go Ingestor & Event Stream", "sub": "Partitioned Kafka / Redpanda log\nSHA-256 idempotent O(1) skip\n76,849 tbl/s incremental skip\nRetry Queue + DLQ (100% recov.)"},
    {"id": "evo", "x": 340, "y": 262, "w": 264, "h": 95, "fill": "#FEE2E2", "stroke": "#DC2626",
     "title": "Schema Evolution Watcher", "sub": "Detects total_amount -> gross_amount\nVersioned snapshots (v1 -> v2)\nCache invalidation + Agent notify"},

    {"id": "kg", "x": 674, "y": 115, "w": 266, "h": 116, "fill": "#DBEAFE", "stroke": "#1D4ED8",
     "title": "Metadata Store & Knowledge Graph", "sub": "PostgreSQL + pgvector (768-dim)\nBusiness Concepts & Certified KPIs\nColumn-level Lineage DAG (0.007ms)\nMulti-tenant isolation (acme/globex)"},
    {"id": "gov", "x": 674, "y": 262, "w": 266, "h": 95, "fill": "#D1FAE5", "stroke": "#059669",
     "title": "RBAC / ABAC Policy Engine", "sub": "Pre-filter authorization (0.0% leak)\nAuto-PII & SOX column masking\nImmutable append-only Audit Log"},

    {"id": "mcp", "x": 1010, "y": 115, "w": 252, "h": 116, "fill": "#F3E8FF", "stroke": "#6D28D9",
     "title": "REST + MCP Agent Context API", "sub": "Hybrid BM25 + Vector + Graph\n97.0% Recall@10 | 0.862 NDCG@10\n5 MCP JSON-RPC 2.0 tools\nLive Amazon Bedrock Nova Lite SQL"},
    {"id": "aws", "x": 1010, "y": 262, "w": 252, "h": 95, "fill": "#FAF7F2", "stroke": "#18181B",
     "title": "CloudFront + S3 + Lambda", "sub": "Private S3 OAC + Lambda URL\n22.4 KB gzipped catalog seed\nServerless zero-idle hosting"},
]

ARROWS = [
    ("src", "ing", "CDC + schemas"),
    ("hf", "ing", "113k DDLs"),
    ("ing", "evo", "diff event"),
    ("ing", "kg", "snapshots"),
    ("evo", "gov", "invalidate"),
    ("kg", "mcp", "graph + vec"),
    ("gov", "mcp", "RBAC filter"),
    ("mcp", "aws", "REST / MCP"),
]


def _esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def build_svg() -> str:
    by_id = {b["id"]: b for b in BOXES}
    lines = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1300 440" width="1300" height="440">',
        "  <defs>",
        '    <marker id="arr" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto">',
        '      <path d="M 1 1.5 L 8.5 5 L 1 8.5" fill="none" stroke="#18181B" stroke-width="2" stroke-linecap="round"/>',
        "    </marker>",
        "  </defs>",
        '  <rect x="0" y="0" width="1300" height="440" rx="10" fill="#FAF7F2"/>',
        '  <text x="36" y="42" font-family="Schibsted Grotesk, system-ui, sans-serif" font-size="21" font-weight="800" fill="#141413">Open Knowledge Catalog — Distributed Agent-Native Enterprise Metadata Infrastructure</text>',
        '  <text x="36" y="65" font-family="Inter, system-ui, sans-serif" font-size="13" fill="#52514E">Go Partitioned Ingestor + Kafka/Redpanda CDC + PostgreSQL/pgvector Knowledge Graph + RBAC/ABAC + MCP JSON-RPC 2.0 + Bedrock SQL</text>',
    ]
    lanes = [
        (36, "1. DATA SOURCES"),
        (340, "2. DISTRIBUTED INGEST & CDC"),
        (674, "3. KNOWLEDGE GRAPH & RBAC"),
        (1010, "4. AGENT MCP API & CLOUD"),
    ]
    for lx, title in lanes:
        lines.append(f'  <text x="{lx}" y="98" font-family="Martian Mono, monospace" font-size="10.5" font-weight="700" fill="#52514E">{_esc(title)}</text>')

    for src, dst, lbl in ARROWS:
        sb, db = by_id[src], by_id[dst]
        if src == "ing" and dst == "evo":
            x1, y1 = sb["x"] + sb["w"] / 2.0, sb["y"] + sb["h"]
            x2, y2 = db["x"] + db["w"] / 2.0, db["y"] - 2
            lines.append(f'  <line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" stroke="#18181B" stroke-width="2" marker-end="url(#arr)"/>')
            continue
        x1, y1 = sb["x"] + sb["w"], sb["y"] + sb["h"] / 2.0
        x2, y2 = db["x"], db["y"] + db["h"] / 2.0
        mx, my = (x1 + x2) / 2.0, (y1 + y2) / 2.0 - 7.0
        d = f"M {x1:.1f} {y1:.1f} C {mx:.1f} {y1:.1f}, {mx:.1f} {y2:.1f}, {x2 - 4:.1f} {y2:.1f}"
        lines.append(f'  <path d="{d}" fill="none" stroke="#18181B" stroke-width="1.9" stroke-dasharray="6 4" marker-end="url(#arr)"/>')
        lines.append(f'  <rect x="{mx - 40:.1f}" y="{my - 10:.1f}" width="80" height="17" rx="4" fill="#FFFFFF" stroke="#18181B" stroke-width="1.2"/>')
        lines.append(f'  <text x="{mx:.1f}" y="{my + 2:.1f}" text-anchor="middle" font-family="Martian Mono, monospace" font-size="9.5" font-weight="700" fill="#141413">{_esc(lbl)}</text>')

    for b in BOXES:
        x, y, w, h = b["x"], b["y"], b["w"], b["h"]
        lines.append(f'  <rect x="{x + 4}" y="{y + 4}" width="{w}" height="{h}" rx="8" fill="#18181B"/>')
        lines.append(f'  <rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{b["fill"]}" stroke="{b["stroke"]}" stroke-width="2.2"/>')
        lines.append(f'  <text x="{x + 14}" y="{y + 26}" font-family="Schibsted Grotesk, system-ui, sans-serif" font-size="14.5" font-weight="800" fill="#141413">{_esc(b["title"])}</text>')
        for i, line in enumerate(b["sub"].split("\n")):
            lines.append(f'  <text x="{x + 14}" y="{y + 46 + i * 16}" font-family="Inter, system-ui, sans-serif" font-size="11.2" fill="#27272A">{_esc(line)}</text>')

    lines.append('  <rect x="36" y="388" width="1226" height="32" rx="6" fill="#18181B"/>')
    lines.append('  <text x="54" y="409" font-family="Martian Mono, monospace" font-size="11" fill="#F4F4F5">Measured Benchmarks: 76,849 tbl/s Incremental Skip | 0.06ms Schema CDC | 97.0% Recall@10 | 872 req/s | 100% Crash Recovery | 0.0% Unauth Leak</text>')
    lines.append("</svg>")
    return "\n".join(lines)


def build_excalidraw() -> dict[str, Any]:
    els = []
    for i, b in enumerate(BOXES):
        els.append({
            "id": b["id"], "type": "rectangle", "x": b["x"], "y": b["y"], "width": b["w"], "height": b["h"],
            "strokeColor": b["stroke"], "backgroundColor": b["fill"], "fillStyle": "solid",
            "strokeWidth": 2, "roughness": 1, "roundness": {"type": 3}, "seed": 3000 + i,
        })
        els.append({
            "id": f"{b['id']}_t", "type": "text", "x": b["x"] + 12, "y": b["y"] + 12,
            "width": b["w"] - 24, "height": b["h"] - 20, "text": f"{b['title']}\n{b['sub']}",
            "fontSize": 14, "fontFamily": 1, "strokeColor": "#141413",
        })
    return {"type": "excalidraw", "version": 2, "source": "open-knowledge-catalog", "elements": els, "appState": {"viewBackgroundColor": "#FAF7F2"}}


def main() -> None:
    svg = build_svg()
    ET.fromstring(svg)
    ex = json.dumps(build_excalidraw(), indent=2)
    for d in (DOCS_DIR, WEB_DIR):
        d.mkdir(parents=True, exist_ok=True)
        (d / "architecture.svg").write_text(svg, encoding="utf-8")
        (d / "architecture.excalidraw").write_text(ex, encoding="utf-8")
    print("Validated and exported Open Knowledge Catalog Excalidraw board.")


if __name__ == "__main__":
    main()
