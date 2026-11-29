"""CLI entrypoint for Open Knowledge Catalog."""
from __future__ import annotations

import argparse
import json
import sys

from .server import get_runtime, run_server


def main() -> None:
    parser = argparse.ArgumentParser(prog="okc", description="Open Knowledge Catalog CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_serve = sub.add_parser("serve", help="Run local Open Knowledge Catalog server")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=8799)

    sub.add_parser("mcp-stdio", help="Run JSON-RPC 2.0 MCP server over stdin/stdout")

    p_eval = sub.add_parser("evolve", help="Simulate schema evolution from CLI")
    p_eval.add_argument("--asset", default="postgresql.core.orders")
    p_eval.add_argument("--old-col", default="total_amount")
    p_eval.add_argument("--new-col", default="gross_amount")
    p_eval.add_argument("--type", default="RENAME_COLUMN")

    args = parser.parse_args()
    if args.cmd == "serve":
        run_server(host=args.host, port=args.port)
    elif args.cmd == "mcp-stdio":
        rt = get_runtime()
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            resp = rt["mcp"].handle_jsonrpc(json.loads(line))
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
    elif args.cmd == "evolve":
        rt = get_runtime()
        out = rt["graph"].apply_schema_evolution(
            asset_by_urn=rt["retriever"].asset_by_urn,
            asset_urn=args.asset,
            old_column=args.old_col,
            new_column=args.new_col,
            change_type=args.type,
        )
        print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
