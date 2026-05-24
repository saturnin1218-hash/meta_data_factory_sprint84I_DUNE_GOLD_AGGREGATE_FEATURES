from __future__ import annotations

from dataclasses import dataclass
from typing import Any

SOURCE_PREFIXES = (
    "open_time", "close_time", "timestamp", "decision_timestamp", "symbol", "interval",
    "binance_", "macro_", "fred_", "alfred_", "defillama_", "yf_", "yfinance_",
    "dune_", "deribit_", "bybit_", "okx_", "feature_", "target_", "qa_",
)

DANGEROUS_UNPREFIXED = {
    "available_at", "published_at", "source_timestamp", "effective_available_at",
    "open_interest", "funding_rate", "mark_price", "index_price", "volume", "price",
}

DOMAIN_PREFIXES = {
    "base_market": ["open_time", "close_time", "timestamp", "open", "high", "low", "close", "volume"],
    "binance_derivatives": ["binance_", "funding_", "metrics_", "mark_", "index_", "premium_"],
    "macro": ["macro_", "fred_", "alfred_"],
    "traditional_market": ["yf_", "yfinance_"],
    "onchain_flow": ["dune_", "defillama_"],
    "options": ["deribit_options_", "deribit_option_", "deribit_iv", "deribit_skew"],
    "deribit": ["deribit_"],
    "cross_exchange_bybit": ["bybit_"],
    "cross_exchange_okx": ["okx_"],
    "engineered_features": ["feature_"],
    "targets": ["target_"],
    "qa_metadata": ["qa_"],
}


@dataclass
class FeatureGovernanceReport:
    column_count: int
    domains: dict[str, list[str]]
    collision_columns: list[str]
    unprefixed_dangerous_columns: list[str]
    unknown_columns: list[str]
    warnings: list[dict[str, Any]]
    errors: list[dict[str, Any]]

    @property
    def status(self) -> str:
        return "error" if self.errors else "ok"

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": "feature_governance_report_v1",
            "status": self.status,
            "column_count": self.column_count,
            "domains": self.domains,
            "collision_columns": self.collision_columns,
            "unprefixed_dangerous_columns": self.unprefixed_dangerous_columns,
            "unknown_columns": self.unknown_columns,
            "warnings": self.warnings,
            "errors": self.errors,
        }


def classify_feature_domains(columns: list[str]) -> dict[str, list[str]]:
    domains: dict[str, list[str]] = {name: [] for name in DOMAIN_PREFIXES}
    domains["unknown"] = []
    for col in columns:
        matched = False
        for domain, prefixes in DOMAIN_PREFIXES.items():
            if any(col == p or col.startswith(p) for p in prefixes):
                domains[domain].append(col)
                matched = True
                break
        if not matched:
            domains["unknown"].append(col)
    return {k: v for k, v in domains.items() if v}


def audit_columns(columns: list[str], *, strict: bool = True, max_columns_warning: int = 750) -> FeatureGovernanceReport:
    cols = [str(c) for c in columns]
    domains = classify_feature_domains(cols)
    collisions = sorted([c for c in cols if c.endswith("_x") or c.endswith("_y")])
    unprefixed = sorted([c for c in cols if c in DANGEROUS_UNPREFIXED])
    unknown = sorted(domains.get("unknown", []))
    warnings: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    if len(cols) > max_columns_warning:
        warnings.append({"type": "very_wide_feature_table", "column_count": len(cols), "threshold": max_columns_warning})
    if collisions:
        errors.append({"type": "join_collision_suffix_columns", "columns": collisions})
    if unprefixed:
        errors.append({"type": "dangerous_unprefixed_columns", "columns": unprefixed})
    if strict:
        forbidden_unknown = [c for c in unknown if c in DANGEROUS_UNPREFIXED]
        if forbidden_unknown:
            errors.append({"type": "unknown_dangerous_columns", "columns": forbidden_unknown})
    return FeatureGovernanceReport(
        column_count=len(cols),
        domains=domains,
        collision_columns=collisions,
        unprefixed_dangerous_columns=unprefixed,
        unknown_columns=unknown,
        warnings=warnings,
        errors=errors,
    )
