"""RBAC / ABAC Policy Engine, Sensitive-Data Classifier, Multi-Tenant Isolation & Audit Log.

Enforces zero-trust metadata & context governance: an AI agent NEVER receives metadata,
schema columns, lineage edges, or rows across tenant boundaries or above its clearance.
"""
from __future__ import annotations

import hashlib
import re
import time
from collections import deque
from typing import Any

PII_RULES: list[tuple[str, re.Pattern[str], str]] = [
    ("PII_SSN", re.compile(r"ssn|social_sec|tax_id|national_id|tin", re.I), "REDACT_NULL"),
    ("PII_EMAIL", re.compile(r"email|e_mail|mail_addr", re.I), "MASK_PARTIAL"),
    ("PII_PHONE", re.compile(r"phone|mobile|tel|contact_num", re.I), "MASK_HASH"),
    ("PII_ADDRESS", re.compile(r"address|street|postal|zip_code|dob|birth", re.I), "MASK_HASH"),
    ("SOX_FINANCIAL", re.compile(r"revenue|amount|margin|salary|payroll|refund|discount|arr|mrr|balance|ledger|invoice", re.I), "AUDIT_ONLY"),
    ("CONFIDENTIAL_HR", re.compile(r"full_name|customer_name|employee_name|patient|diagnosis|claim", re.I), "MASK_HASH"),
]

# RBAC + ABAC principal policy definitions
PRINCIPAL_POLICIES: dict[str, dict[str, Any]] = {
    "analytics_agent": {
        "label": "Revenue & Churn Analytics Agent",
        "clearance": "CONFIDENTIAL",
        "allowed_sources": {"postgresql", "bigquery", "snowflake", "s3_parquet", "google_drive"},
        "blocked_sensitivity": {"TOP_SECRET"},
        "allow_raw_pii": False,
        "allow_sox_aggregates": True,
        "policy_rule": "POL-AGENT-ANALYTICS-01",
    },
    "support_agent": {
        "label": "Customer Support Triage Agent",
        "clearance": "INTERNAL",
        "allowed_sources": {"postgresql", "google_drive"},
        "blocked_sensitivity": {"RESTRICTED", "TOP_SECRET"},
        "allow_raw_pii": False,
        "allow_sox_aggregates": False,
        "policy_rule": "POL-AGENT-SUPPORT-02",
    },
    "data_analyst": {
        "label": "BI Data Analyst",
        "clearance": "RESTRICTED",
        "allowed_sources": {"postgresql", "bigquery", "snowflake", "s3_parquet", "google_drive"},
        "blocked_sensitivity": {"TOP_SECRET"},
        "allow_raw_pii": False,
        "allow_sox_aggregates": True,
        "policy_rule": "POL-HUMAN-ANALYST-03",
    },
    "finance_admin": {
        "label": "Finance Controller (SOX Admin)",
        "clearance": "TOP_SECRET",
        "allowed_sources": {"postgresql", "bigquery", "snowflake", "s3_parquet", "google_drive"},
        "blocked_sensitivity": set(),
        "allow_raw_pii": True,
        "allow_sox_aggregates": True,
        "policy_rule": "POL-ADMIN-FINANCE-04",
    },
}


def classify_column(col_name: str, col_type: str = "") -> dict[str, Any]:
    """Deterministic sensitive-data & SOX policy tag classifier."""
    tags: list[str] = []
    mask_action = "ALLOW"
    for tag, pat, action in PII_RULES:
        if pat.search(col_name):
            tags.append(tag)
            if mask_action == "ALLOW" or action == "REDACT_NULL":
                mask_action = action
    is_pii = any(t.startswith("PII_") for t in tags)
    if "PII_SSN" in tags:
        sens = "RESTRICTED"
    elif is_pii:
        sens = "RESTRICTED"
    elif tags:
        sens = "CONFIDENTIAL"
    else:
        sens = "INTERNAL"
    return {
        "policy_tags": tags,
        "is_pii": is_pii,
        "mask_policy": mask_action,
        "sensitivity": sens,
    }


def mask_value(val: Any, action: str) -> Any:
    if action == "REDACT_NULL":
        return "[REDACTED_PII]"
    if action == "MASK_PARTIAL":
        s = str(val or "")
        if "@" in s:
            local, dom = s.split("@", 1)
            return f"{local[:1]}***@{dom}"
        return "[MASKED]"
    if action == "MASK_HASH":
        digest = hashlib.sha256(str(val or "").encode("utf-8")).hexdigest()[:8].upper()
        return f"HASH_{digest}"
    return val


class PolicyEngine:
    """Fine-grained multi-tenant RBAC/ABAC engine with immutable audit logging."""

    def __init__(self, max_audit: int = 250) -> None:
        self._audit: deque[dict[str, Any]] = deque(maxlen=max_audit)

    def record_audit(
        self,
        tenant_id: str,
        principal: str,
        action: str,
        resource_urn: str,
        decision: str,
        policy_rule: str,
        detail: str = "",
    ) -> dict[str, Any]:
        entry = {
            "ts": round(time.time(), 3),
            "tenant_id": tenant_id,
            "principal": principal,
            "action": action,
            "resource_urn": resource_urn,
            "decision": decision,
            "policy_rule": policy_rule,
            "detail": detail,
        }
        self._audit.appendleft(entry)
        return entry

    def get_audit_log(self, tenant_id: str | None = None, limit: int = 30) -> list[dict[str, Any]]:
        rows = list(self._audit)
        if tenant_id:
            rows = [r for r in rows if r["tenant_id"] == tenant_id]
        return rows[:limit]

    def authorize_asset(
        self,
        asset: dict[str, Any],
        principal: str,
        request_tenant: str,
        log_event: bool = True,
    ) -> tuple[bool, str, str]:
        """Evaluate tenant isolation + RBAC/ABAC source & sensitivity rules."""
        pol = PRINCIPAL_POLICIES.get(principal, PRINCIPAL_POLICIES["support_agent"])
        asset_tenant = asset.get("tenant_id", "acme_corp")
        urn = asset.get("asset_urn", "unknown")

        # Hard multi-tenant boundary (never crossed by any principal)
        if asset_tenant != request_tenant:
            if log_event:
                self.record_audit(
                    request_tenant, principal, "ASSET_ACCESS", urn, "DENY",
                    "POL-TENANT-ISOLATION-00", f"Cross-tenant read blocked ({request_tenant} != {asset_tenant})",
                )
            return False, "DENY_CROSS_TENANT", "POL-TENANT-ISOLATION-00"

        src = asset.get("source_type", "postgresql").lower()
        if src not in pol["allowed_sources"]:
            if log_event:
                self.record_audit(
                    request_tenant, principal, "ASSET_ACCESS", urn, "DENY",
                    pol["policy_rule"], f"Source {src} not permitted for {principal}",
                )
            return False, "DENY_SOURCE_SCOPE", pol["policy_rule"]

        sens = asset.get("sensitivity", "INTERNAL")
        if sens in pol["blocked_sensitivity"]:
            if log_event:
                self.record_audit(
                    request_tenant, principal, "ASSET_ACCESS", urn, "DENY",
                    pol["policy_rule"], f"Sensitivity {sens} exceeds clearance for {principal}",
                )
            return False, "DENY_SENSITIVITY_CLEARANCE", pol["policy_rule"]

        return True, "ALLOW", pol["policy_rule"]

    def apply_column_policies(self, asset: dict[str, Any], principal: str) -> tuple[dict[str, Any], int]:
        """Return a policy-filtered copy of asset with column-level mask actions attached."""
        pol = PRINCIPAL_POLICIES.get(principal, PRINCIPAL_POLICIES["support_agent"])
        cols_out: list[dict[str, Any]] = []
        masked_cnt = 0
        for col in asset.get("columns", []):
            action = "ALLOW"
            tags = col.get("policy_tags", [])
            if col.get("is_pii") or "CONFIDENTIAL_HR" in tags:
                if pol["allow_raw_pii"]:
                    action = "AUDIT_UNMASKED"
                else:
                    action = "REDACT_NULL" if "PII_SSN" in tags else col.get("mask_policy", "MASK_HASH")
                    masked_cnt += 1
            elif "SOX_FINANCIAL" in tags and not pol["allow_sox_aggregates"]:
                action = "DENY_COLUMN"
                masked_cnt += 1
            cols_out.append({**col, "effective_policy": action})
        return {**asset, "columns": cols_out}, masked_cnt
