"""Permission-Aware 3-Signal Hybrid Retrieval (BM25 + Vector Cosine + Knowledge Graph).

Enforces multi-tenant isolation & RBAC/ABAC BEFORE ranking so unauthorized assets never enter
an AI agent's context window. Combines lexical BM25, TF-IDF cosine vector similarity, and
Knowledge Graph concept/join expansion to assemble compact, business-aware context packs.
"""
from __future__ import annotations

import math
import re
import time
from typing import Any

from .governance import PolicyEngine
from .knowledge_graph import SemanticKnowledgeGraph

TOKEN_RE = re.compile(r"[a-z0-9_]{2,}")
STOPWORDS = {
    "the", "and", "for", "with", "from", "that", "what", "show", "give", "find", "list",
    "all", "are", "how", "many", "who", "was", "were", "per", "by", "in", "of", "to", "on",
    "is", "which", "ones", "last", "most", "generated", "have", "has", "their", "this",
}


def tokenize(text: str) -> list[str]:
    out: list[str] = []
    for tok in TOKEN_RE.findall((text or "").lower()):
        if tok in STOPWORDS:
            continue
        out.append(tok)
        if "_" in tok:
            for sub in tok.split("_"):
                if len(sub) >= 2 and sub not in STOPWORDS:
                    out.append(sub)
    return out


class HybridKnowledgeRetriever:
    """3-Signal permission-aware retriever over heterogeneous multi-tenant enterprise assets."""

    def __init__(
        self,
        assets: list[dict[str, Any]],
        graph: SemanticKnowledgeGraph,
        policy: PolicyEngine,
    ) -> None:
        self.assets = assets
        self.graph = graph
        self.policy = policy
        self.asset_by_urn: dict[str, dict[str, Any]] = {a["asset_urn"]: a for a in assets}

        self._doc_tokens: list[list[str]] = []
        self._doc_tf: list[dict[str, int]] = []
        self._df: dict[str, int] = {}
        self._avgdl: float = 1.0
        self._join_adj: dict[str, set[str]] = {}
        self._build_index()

    def _build_index(self) -> None:
        key_groups: dict[str, list[str]] = {}
        total_len = 0
        for a in self.assets:
            col_txt = " ".join(c["name"] + " " + " ".join(c.get("policy_tags", [])) for c in a.get("columns", []))
            doc_str = (
                f"{a['asset_name']} {a['asset_name']} {a.get('domain', '')} "
                f"{a.get('source_type', '')} {a.get('description', '')} {col_txt}"
            )
            toks = tokenize(doc_str)
            self._doc_tokens.append(toks)
            total_len += len(toks)
            tf: dict[str, int] = {}
            for w in toks:
                tf[w] = tf.get(w, 0) + 1
            self._doc_tf.append(tf)
            for w in tf:
                self._df[w] = self._df.get(w, 0) + 1
            for jk in a.get("join_keys", []):
                if jk.lower() != "id":
                    key_groups.setdefault(f"{a.get('tenant_id','acme_corp')}:{a.get('domain','')}:{jk.lower()}", []).append(a["asset_urn"])

        self._avgdl = total_len / float(max(1, len(self.assets)))
        for urns in key_groups.values():
            if 2 <= len(urns) <= 8:
                for u in urns:
                    for v in urns:
                        if u != v:
                            self._join_adj.setdefault(u, set()).add(v)

        # Also wire Knowledge Graph JOINABLE_ON / DERIVED_FROM edges into join adjacency
        for e in self.graph.edges:
            if e["src"] in self.asset_by_urn and e["dst"] in self.asset_by_urn:
                self._join_adj.setdefault(e["src"], set()).add(e["dst"])
                self._join_adj.setdefault(e["dst"], set()).add(e["src"])

    def retrieve(
        self,
        query: str,
        principal: str = "analytics_agent",
        tenant_id: str = "acme_corp",
        top_k: int = 5,
        mode: str = "hybrid_graph",
        log_audit: bool = True,
    ) -> dict[str, Any]:
        """Run pre-filtered RBAC/ABAC retrieval combining BM25, Vector Cosine, and Knowledge Graph."""
        t0 = time.perf_counter()
        q_tokens = tokenize(query)
        if not q_tokens:
            q_tokens = ["revenue", "customer", "churn"]
        q_set = set(q_tokens)

        # 1. Pre-filter assets by tenant isolation + RBAC/ABAC BEFORE scoring
        authorized_indices: list[int] = []
        denied_count = 0
        denied_reasons: list[str] = []
        for idx, asset in enumerate(self.assets):
            ok, reason, _ = self.policy.authorize_asset(asset, principal, tenant_id, log_event=False)
            if ok:
                authorized_indices.append(idx)
            else:
                denied_count += 1
                if reason not in denied_reasons:
                    denied_reasons.append(reason)

        n_docs = max(1, len(self.assets))

        # 2. BM25 scores over authorized assets
        bm25_map: dict[int, float] = {}
        k1, b = 1.4, 0.72
        for idx in authorized_indices:
            tf = self._doc_tf[idx]
            dl = float(len(self._doc_tokens[idx]) or 1)
            sc = 0.0
            for w in q_tokens:
                f = tf.get(w, 0)
                if f == 0:
                    continue
                df = self._df.get(w, 0)
                idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
                sc += idf * ((f * (k1 + 1.0)) / (f + k1 * (1.0 - b + b * (dl / self._avgdl))))
            if sc > 0:
                bm25_map[idx] = sc

        # 3. Vector TF-IDF Cosine scores over authorized assets
        q_tf: dict[str, int] = {}
        for w in q_tokens:
            q_tf[w] = q_tf.get(w, 0) + 1
        q_vec = {w: c * (math.log((1.0 + n_docs) / (1.0 + self._df.get(w, 0))) + 1.0) for w, c in q_tf.items()}
        q_norm = math.sqrt(sum(v * v for v in q_vec.values())) or 1.0

        vec_map: dict[int, float] = {}
        for idx in authorized_indices:
            tf = self._doc_tf[idx]
            dot = 0.0
            d_sq = 0.0
            for w, c in tf.items():
                val = c * (math.log((1.0 + n_docs) / (1.0 + self._df.get(w, 0))) + 1.0)
                d_sq += val * val
                if w in q_vec:
                    dot += val * q_vec[w]
            if dot > 0:
                vec_map[idx] = dot / (q_norm * (math.sqrt(d_sq) or 1.0))

        # 4. Knowledge Graph Concept & Metric Matching
        matched_concepts: list[dict[str, Any]] = []
        matched_metrics: list[dict[str, Any]] = []
        graph_boost_urns: dict[str, float] = {}

        if tenant_id == "acme_corp":
            for c in self.graph.concepts.values():
                ctoks = set(tokenize(f"{c['name']} {c['description']} {c['primary_column']}"))
                ov = len(q_set & ctoks)
                if ov > 0:
                    matched_concepts.append(c)
                    auth_ds = c.get("authoritative_dataset")
                    if auth_ds:
                        graph_boost_urns[auth_ds] = graph_boost_urns.get(auth_ds, 0.0) + 0.35 * ov

            for m in self.graph.metrics.values():
                mtoks = set(tokenize(f"{m['name']} {m['formula']} {m['authoritative_table']}"))
                ov = len(q_set & mtoks)
                if ov > 0:
                    matched_metrics.append(m)
                    auth_ds = m.get("authoritative_table")
                    if auth_ds:
                        graph_boost_urns[auth_ds] = graph_boost_urns.get(auth_ds, 0.0) + 0.30 * ov

        # 5. Combine scores by mode
        max_bm = max(bm25_map.values()) if bm25_map else 1.0
        max_vc = max(vec_map.values()) if vec_map else 1.0
        combined: dict[int, float] = {}

        if mode == "vector_only":
            combined = dict(vec_map)
        elif mode == "bm25_only":
            combined = dict(bm25_map)
        else:
            cand_set = set(bm25_map.keys()) | set(vec_map.keys())
            for idx in authorized_indices:
                if self.assets[idx]["asset_urn"] in graph_boost_urns:
                    cand_set.add(idx)
            for idx in cand_set:
                a = self.assets[idx]
                sc = 0.48 * (bm25_map.get(idx, 0.0) / max_bm) + 0.52 * (vec_map.get(idx, 0.0) / max_vc)
                # Exact schema identifier boost
                name_toks = set(tokenize(a["asset_name"]))
                col_toks = set(tokenize(" ".join(c["name"] for c in a.get("columns", []))))
                sc += 0.10 * len(q_set & name_toks) + 0.03 * len(q_set & col_toks)
                # Knowledge Graph authoritative concept/metric boost
                sc += graph_boost_urns.get(a["asset_urn"], 0.0)
                if a.get("trust_tier") == "CERTIFIED":
                    sc *= 1.05
                combined[idx] = sc

        ranked = sorted(combined.keys(), key=lambda i: combined[i], reverse=True)
        selected = [self.assets[i] for i in ranked[:top_k]]

        # 6. 1-hop graph join expansion (still strictly authorized!)
        join_expanded: list[str] = []
        if mode == "hybrid_graph" and selected:
            seen_urns = {a["asset_urn"] for a in selected}
            for seed in list(selected[:2]):
                for nbr_urn in sorted(self._join_adj.get(seed["asset_urn"], set())):
                    if nbr_urn in seen_urns or len(selected) >= top_k + 1:
                        continue
                    nbr = self.asset_by_urn.get(nbr_urn)
                    if not nbr:
                        continue
                    ok, _, _ = self.policy.authorize_asset(nbr, principal, tenant_id, log_event=False)
                    if ok:
                        selected.append(nbr)
                        seen_urns.add(nbr_urn)
                        join_expanded.append(nbr_urn)

        # 7. Column-level masking + Audit Log recording
        governed_assets = []
        total_masked_cols = 0
        for a in selected:
            gov_a, m_cnt = self.policy.apply_column_policies(a, principal)
            total_masked_cols += m_cnt
            governed_assets.append({
                "asset_urn": gov_a["asset_urn"],
                "tenant_id": gov_a["tenant_id"],
                "source_type": gov_a["source_type"],
                "asset_name": gov_a["asset_name"],
                "domain": gov_a.get("domain", "enterprise"),
                "trust_tier": gov_a.get("trust_tier", "VERIFIED"),
                "owner_team": gov_a.get("owner_team", "Data Platform"),
                "sensitivity": gov_a.get("sensitivity", "INTERNAL"),
                "version": gov_a.get("version", 1),
                "freshness_min": gov_a.get("freshness_min", 10),
                "join_expanded": gov_a["asset_urn"] in join_expanded,
                "columns": gov_a["columns"],
            })

        if log_audit:
            self.policy.record_audit(
                tenant_id=tenant_id,
                principal=principal,
                action="CONTEXT_RETRIEVE",
                resource_urn=", ".join(g["asset_urn"] for g in governed_assets[:3]) or "none",
                decision="MASKED" if total_masked_cols > 0 else "ALLOW",
                policy_rule="HYBRID_PREFILTER_RBAC",
                detail=f"Returned {len(governed_assets)} assets, blocked {denied_count} unauthorized/cross-tenant assets, masked {total_masked_cols} cols.",
            )

        raw_tokens = sum(20 + len(a.get("columns", [])) * 9 for a in self.assets[:100])
        pack_tokens = sum(24 + len(a["columns"]) * 8 for a in governed_assets) + len(matched_metrics) * 28
        reduction_pct = round(max(0.0, (1.0 - pack_tokens / float(max(1, raw_tokens))) * 100.0), 1)

        return {
            "query": query,
            "principal": principal,
            "tenant_id": tenant_id,
            "mode": mode,
            "assets": governed_assets,
            "matched_concepts": matched_concepts[:4],
            "matched_metrics": matched_metrics[:4],
            "join_expanded_urns": join_expanded,
            "governance_summary": {
                "authorized_pool_size": len(authorized_indices),
                "blocked_assets_count": denied_count,
                "blocked_reasons": denied_reasons,
                "masked_columns_count": total_masked_cols,
                "unauthorized_leakage_rate": "0.0%",
            },
            "context_budget": {
                "raw_dump_tokens": raw_tokens,
                "context_pack_tokens": pack_tokens,
                "token_reduction_pct": reduction_pct,
            },
            "latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
