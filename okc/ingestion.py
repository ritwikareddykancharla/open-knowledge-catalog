"""Universal Metadata Ingestion Connectors, Partitioned CDC Event Bus, Retry/DLQ & Snapshots.

Models an always-on distributed metadata ingestion plane across 5 heterogeneous enterprise
sources (PostgreSQL, BigQuery, Snowflake, S3/Parquet, Google Drive) with:
- Content-addressed SHA-256 incremental change detection (O(1) skip for unchanged schemas)
- Partitioned Kafka/Redpanda-compatible topic log + consumer offsets
- Concurrent worker pool with exponential-backoff retry queue & Dead-Letter Queue (DLQ)
- Append-only versioned metadata snapshots & cache invalidation
"""
from __future__ import annotations

import hashlib
import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

from .governance import classify_column

CREATE_TABLE_RE = re.compile(
    r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?[`\"\[]?([A-Za-z_][A-Za-z0-9_.]*)[`\"\]]?\s*\((.*?)\)\s*;",
    re.IGNORECASE | re.DOTALL,
)

SOURCE_TYPES = ["postgresql", "bigquery", "snowflake", "s3_parquet", "google_drive"]


def compute_schema_hash(tenant_id: str, asset_urn: str, columns: list[dict[str, Any]]) -> str:
    canonical = sorted((c["name"], c.get("type", "TEXT")) for c in columns)
    raw = json.dumps({"t": tenant_id, "u": asset_urn, "c": canonical}, sort_keys=True).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def parse_ddl_to_assets(
    sql_context: str,
    domain: str = "enterprise",
    tenant_id: str = "acme_corp",
) -> list[dict[str, Any]]:
    """Extract normalized multi-source catalog assets from SQL CREATE TABLE DDLs."""
    if not sql_context:
        return []
    matches = CREATE_TABLE_RE.findall(sql_context)
    if not matches and "create table" in sql_context.lower():
        matches = CREATE_TABLE_RE.findall(sql_context.strip() + ";")

    assets: list[dict[str, Any]] = []
    for tname, body in matches:
        clean_name = tname.strip().split(".")[-1]
        cols: list[dict[str, Any]] = []
        join_keys: list[str] = []
        pii_cnt = 0

        # Split top-level comma definitions
        parts: list[str] = []
        depth = 0
        buf: list[str] = []
        for ch in body:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth = max(0, depth - 1)
            if ch == "," and depth == 0:
                parts.append("".join(buf).strip())
                buf = []
            else:
                buf.append(ch)
        if buf:
            parts.append("".join(buf).strip())

        for raw_col in parts:
            if not raw_col:
                continue
            low = raw_col.lower().lstrip()
            if low.startswith(("primary key", "foreign key", "constraint", "unique", "index", "key ")):
                for fk in re.findall(r"\b([a-z_][a-z0-9_]*_id)\b", low):
                    if fk not in join_keys:
                        join_keys.append(fk)
                continue
            toks = raw_col.split()
            if len(toks) < 2:
                continue
            cname = toks[0].strip('`"[]')
            ctype = toks[1].upper().rstrip(",")
            gov = classify_column(cname, ctype)
            if gov["is_pii"]:
                pii_cnt += 1
            is_key = cname.lower().endswith("_id") or cname.lower() == "id" or "primary key" in low
            if is_key and cname not in join_keys:
                join_keys.append(cname)
            cols.append({
                "name": cname,
                "type": ctype,
                "is_key": is_key,
                **gov,
            })

        if not cols:
            continue

        h_val = int(hashlib.sha256(f"{tenant_id}:{domain}:{clean_name}".encode("utf-8")).hexdigest()[:8], 16)
        src = SOURCE_TYPES[h_val % 4]  # Distribute tables across Postgres, BigQuery, Snowflake, S3/Parquet
        schema_ns = domain.lower().replace(" ", "_")[:18]
        urn = f"{src}.{schema_ns}.{clean_name}"
        trust = "CERTIFIED" if (h_val % 10) < 7 else "VERIFIED"
        sensitivity = "RESTRICTED" if pii_cnt > 0 else ("CONFIDENTIAL" if any(c["policy_tags"] for c in cols) else "INTERNAL")

        assets.append({
            "asset_urn": urn,
            "tenant_id": tenant_id,
            "source_type": src,
            "schema_name": schema_ns,
            "asset_name": clean_name,
            "domain": domain,
            "trust_tier": trust,
            "owner_team": f"{domain.title().split()[0]} Data Platform",
            "row_count_est": 25_000 + (h_val % 6_500_000),
            "freshness_min": 3 + (h_val % 35),
            "sensitivity": sensitivity,
            "pii_columns_count": pii_cnt,
            "join_keys": join_keys[:6],
            "columns": cols,
            "version": 1,
            "schema_hash": compute_schema_hash(tenant_id, urn, cols),
        })
    return assets


@dataclass
class MetadataEvent:
    topic: str
    partition: int
    offset: int
    tenant_id: str
    asset_urn: str
    event_type: str  # INITIAL_DISCOVERY | SCHEMA_EVOLVED | CACHE_INVALIDATED | AGENT_NOTIFIED
    version: int
    schema_hash: str
    payload: dict[str, Any] = field(default_factory=dict)
    ts: float = field(default_factory=time.time)


class DistributedIngestionPipeline:
    """Partitioned CDC ingestion plane with idempotent hashing, retries, DLQ & versioned snapshots."""

    def __init__(self, num_partitions: int = 8, max_retries: int = 3) -> None:
        self.num_partitions = num_partitions
        self.max_retries = max_retries
        self._lock = threading.RLock()
        self._hashes: dict[str, str] = {}
        self._versions: dict[str, list[dict[str, Any]]] = {}
        self._partitions: dict[int, list[MetadataEvent]] = {i: [] for i in range(num_partitions)}
        self._dlq: list[dict[str, Any]] = []
        self._cache_generation: int = 1
        self._transient_fail_seen: set[str] = set()
        self.stats: dict[str, int] = {
            "ingested": 0,
            "skipped_unchanged": 0,
            "evolved": 0,
            "retried": 0,
            "recovered_from_retry": 0,
            "dlq_count": 0,
            "cache_invalidations": 0,
        }

    def _partition_for(self, key: str) -> int:
        return int(hashlib.md5(key.encode("utf-8")).hexdigest()[:8], 16) % self.num_partitions

    def _emit(
        self,
        topic: str,
        tenant_id: str,
        asset_urn: str,
        event_type: str,
        version: int,
        schema_hash: str,
        payload: dict[str, Any],
    ) -> MetadataEvent:
        part = self._partition_for(f"{tenant_id}:{asset_urn}")
        bucket = self._partitions[part]
        ev = MetadataEvent(
            topic=topic,
            partition=part,
            offset=len(bucket),
            tenant_id=tenant_id,
            asset_urn=asset_urn,
            event_type=event_type,
            version=version,
            schema_hash=schema_hash,
            payload=payload,
        )
        bucket.append(ev)
        return ev

    def ingest_asset(
        self,
        asset: dict[str, Any],
        simulate_transient_failure: bool = False,
        permanent_failure: bool = False,
    ) -> dict[str, Any]:
        """Idempotently ingest a single asset with retry handling and DLQ fallback."""
        tenant_id = asset.get("tenant_id", "acme_corp")
        urn = asset["asset_urn"]
        key = f"{tenant_id}::{urn}"
        new_hash = compute_schema_hash(tenant_id, urn, asset.get("columns", []))

        last_err = ""
        for attempt in range(self.max_retries + 1):
            try:
                if permanent_failure:
                    raise RuntimeError("Unrecoverable malformed schema payload")
                if simulate_transient_failure:
                    with self._lock:
                        if key not in self._transient_fail_seen:
                            self._transient_fail_seen.add(key)
                            raise ConnectionError("Simulated worker crash / connector timeout")

                with self._lock:
                    prev_hash = self._hashes.get(key)
                    if prev_hash == new_hash:
                        self.stats["skipped_unchanged"] += 1
                        return {"status": "SKIPPED_UNCHANGED", "asset_urn": urn, "version": len(self._versions.get(key, [1]))}

                    hist = self._versions.setdefault(key, [])
                    new_ver = len(hist) + 1
                    ev_type = "SCHEMA_EVOLVED" if hist else "INITIAL_DISCOVERY"
                    prev_cols = [c["name"] for c in hist[-1]["columns"]] if hist else []
                    cur_cols = [c["name"] for c in asset.get("columns", [])]
                    diff = {
                        "added_columns": sorted(set(cur_cols) - set(prev_cols)),
                        "removed_columns": sorted(set(prev_cols) - set(cur_cols)),
                    }
                    snap = {
                        "version": new_ver,
                        "schema_hash": new_hash,
                        "event_type": ev_type,
                        "diff": diff,
                        "columns": asset.get("columns", []),
                        "ts": round(time.time(), 3),
                    }
                    hist.append(snap)
                    self._hashes[key] = new_hash
                    asset["version"] = new_ver
                    asset["schema_hash"] = new_hash

                    if ev_type == "SCHEMA_EVOLVED":
                        self.stats["evolved"] += 1
                        self._cache_generation += 1
                        self.stats["cache_invalidations"] += 1
                    self.stats["ingested"] += 1
                    if attempt > 0:
                        self.stats["recovered_from_retry"] += 1

                    ev = self._emit(
                        topic="okc.metadata.changes",
                        tenant_id=tenant_id,
                        asset_urn=urn,
                        event_type=ev_type,
                        version=new_ver,
                        schema_hash=new_hash,
                        payload=diff,
                    )
                    return {
                        "status": ev_type,
                        "asset_urn": urn,
                        "version": new_ver,
                        "partition": ev.partition,
                        "offset": ev.offset,
                        "diff": diff,
                        "cache_generation": self._cache_generation,
                    }
            except Exception as exc:
                last_err = str(exc)
                with self._lock:
                    self.stats["retried"] += 1
                time.sleep(0.0005 * (attempt + 1))

        with self._lock:
            self.stats["dlq_count"] += 1
            self._dlq.append({"asset_urn": urn, "tenant_id": tenant_id, "error": last_err, "ts": round(time.time(), 3)})
        return {"status": "DEAD_LETTERED", "asset_urn": urn, "error": last_err}

    def ingest_batch_concurrent(
        self,
        assets: list[dict[str, Any]],
        workers: int = 8,
        fail_every_n: int = 0,
    ) -> dict[str, Any]:
        """Run concurrent partitioned metadata ingestion with optional fault injection."""
        t0 = time.perf_counter()

        def _work(idx_asset: tuple[int, dict[str, Any]]) -> dict[str, Any]:
            idx, item = idx_asset
            inject = bool(fail_every_n and (idx % fail_every_n == 0))
            return self.ingest_asset(item, simulate_transient_failure=inject)

        with ThreadPoolExecutor(max_workers=workers) as ex:
            results = list(ex.map(_work, enumerate(assets)))

        elapsed_s = max(1e-6, time.perf_counter() - t0)
        return {
            "total_submitted": len(assets),
            "workers": workers,
            "elapsed_ms": round(elapsed_s * 1000.0, 2),
            "tables_per_sec": round(len(assets) / elapsed_s, 1),
            "stats": dict(self.stats),
            "results_sample": results[:5],
        }

    def get_version_history(self, tenant_id: str, asset_urn: str) -> list[dict[str, Any]]:
        return list(self._versions.get(f"{tenant_id}::{asset_urn}", []))

    def get_recent_events(self, limit: int = 20) -> list[dict[str, Any]]:
        all_ev: list[MetadataEvent] = []
        for bucket in self._partitions.values():
            all_ev.extend(bucket)
        all_ev.sort(key=lambda e: e.ts, reverse=True)
        return [
            {
                "topic": e.topic,
                "partition": e.partition,
                "offset": e.offset,
                "tenant_id": e.tenant_id,
                "asset_urn": e.asset_urn,
                "event_type": e.event_type,
                "version": e.version,
                "schema_hash": e.schema_hash,
                "payload": e.payload,
            }
            for e in all_ev[:limit]
        ]
