from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Iterable

import yaml
from pathlib import Path


class MetadataRulePolicyError(RuntimeError):
    """Raised when metadata rules violate the Gold PIT/governance contract."""


@dataclass(frozen=True)
class MetadataRule:
    rule_id: str
    output_column: str
    expression: str = ""
    depends_on_rules: tuple[str, ...] = ()
    depends_on_columns: tuple[str, ...] = ()
    execution_stage: str = "gold"
    execution_order: int | None = None
    pit_safe: bool = True
    allow_future_window: bool = False

    @classmethod
    def from_mapping(cls, raw: dict[str, Any]) -> "MetadataRule":
        if not isinstance(raw, dict):
            raise MetadataRulePolicyError("Chaque metadata rule doit être un dictionnaire")
        rule_id = str(raw.get("rule_id") or raw.get("id") or "").strip()
        output_column = str(raw.get("output_column") or raw.get("column") or "").strip()
        if not rule_id:
            raise MetadataRulePolicyError("metadata rule sans rule_id")
        if not output_column:
            raise MetadataRulePolicyError(f"{rule_id}: output_column manquant")
        return cls(
            rule_id=rule_id,
            output_column=output_column,
            expression=str(raw.get("expression") or raw.get("sql") or ""),
            depends_on_rules=tuple(str(x).strip() for x in (raw.get("depends_on_rules") or []) if str(x).strip()),
            depends_on_columns=tuple(str(x).strip() for x in (raw.get("depends_on_columns") or []) if str(x).strip()),
            execution_stage=str(raw.get("execution_stage") or "gold"),
            execution_order=int(raw["execution_order"]) if raw.get("execution_order") is not None else None,
            pit_safe=bool(raw.get("pit_safe", True)),
            allow_future_window=bool(raw.get("allow_future_window", False)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "output_column": self.output_column,
            "expression": self.expression,
            "depends_on_rules": list(self.depends_on_rules),
            "depends_on_columns": list(self.depends_on_columns),
            "execution_stage": self.execution_stage,
            "execution_order": self.execution_order,
            "pit_safe": self.pit_safe,
            "allow_future_window": self.allow_future_window,
        }


# Conservative patterns: Gold clean may only use present or past data. Future-looking
# constructs belong to labels/targets/backtest-only layers, not to PIT-safe features.
FORBIDDEN_SQL_PATTERNS: tuple[tuple[str, str], ...] = (
    (r"\blead\s*\(", "LEAD() is future-looking"),
    (r"\bfirst_value\s*\([^)]*\)\s*over\s*\([^)]*following", "FIRST_VALUE with FOLLOWING is future-looking"),
    (r"\blast_value\s*\([^)]*\)\s*over\s*\([^)]*following", "LAST_VALUE with FOLLOWING is future-looking"),
    (r"\brows\s+between\b[^;]*\bfollowing\b", "ROWS ... FOLLOWING is future-looking"),
    (r"\brange\s+between\b[^;]*\bfollowing\b", "RANGE ... FOLLOWING is future-looking"),
    (r"\bunbounded\s+following\b", "UNBOUNDED FOLLOWING is future-looking"),
    (r"\bfollowing\b", "FOLLOWING window frame is future-looking"),
)

FORBIDDEN_OUTPUT_PATTERNS: tuple[tuple[str, str], ...] = (
    (r"(^|_)next(_|$)", "next_* columns are future labels, not Gold features"),
    (r"(^|_)future(_|$)", "future_* columns are future labels, not Gold features"),
    (r"(^|_)target(_|$)", "target_* columns are forbidden in Gold clean"),
    (r"(^|_)label(_|$)", "label_* columns are forbidden in Gold clean"),
    (r"time_to_next", "time_to_next_* is future-looking"),
    (r"next_event", "next_event is future-looking"),
)


def _normalise_expr(expr: str) -> str:
    # Strip SQL comments before pattern matching to avoid accidental bypass/noise.
    expr = re.sub(r"--.*?(\n|$)", " ", expr)
    expr = re.sub(r"/\*.*?\*/", " ", expr, flags=re.DOTALL)
    return " ".join(expr.lower().split())


def validate_rule_pit_safety(rule: MetadataRule, *, gold_clean: bool = True) -> list[str]:
    errors: list[str] = []
    expr = _normalise_expr(rule.expression)
    output = rule.output_column.lower()
    if gold_clean and rule.pit_safe is not True:
        errors.append(f"{rule.rule_id}: pit_safe doit être true pour Gold clean")
    if gold_clean and rule.allow_future_window:
        errors.append(f"{rule.rule_id}: allow_future_window interdit dans Gold clean")
    if gold_clean:
        for pattern, reason in FORBIDDEN_OUTPUT_PATTERNS:
            if re.search(pattern, output, flags=re.IGNORECASE):
                errors.append(f"{rule.rule_id}: output_column={rule.output_column!r} interdit: {reason}")
        for pattern, reason in FORBIDDEN_SQL_PATTERNS:
            if re.search(pattern, expr, flags=re.IGNORECASE):
                errors.append(f"{rule.rule_id}: expression interdite: {reason}")
    return errors


def build_rule_dag(rules: Iterable[MetadataRule]) -> list[MetadataRule]:
    rule_list = list(rules)
    by_id: dict[str, MetadataRule] = {}
    output_to_rule: dict[str, str] = {}
    for rule in rule_list:
        if rule.rule_id in by_id:
            raise MetadataRulePolicyError(f"rule_id dupliqué: {rule.rule_id}")
        if rule.output_column in output_to_rule:
            raise MetadataRulePolicyError(f"output_column dupliqué: {rule.output_column}")
        by_id[rule.rule_id] = rule
        output_to_rule[rule.output_column] = rule.rule_id

    # Convert column dependencies on derived columns into rule dependencies.
    deps: dict[str, set[str]] = {r.rule_id: set(r.depends_on_rules) for r in rule_list}
    for rule in rule_list:
        for col in rule.depends_on_columns:
            dep_rule = output_to_rule.get(col)
            if dep_rule and dep_rule != rule.rule_id:
                deps[rule.rule_id].add(dep_rule)

    missing = sorted({d for ds in deps.values() for d in ds if d not in by_id})
    if missing:
        raise MetadataRulePolicyError("depends_on_rules inconnues: " + ", ".join(missing))

    indegree = {rid: len(ds) for rid, ds in deps.items()}
    children: dict[str, set[str]] = {rid: set() for rid in by_id}
    for rid, ds in deps.items():
        for dep in ds:
            children[dep].add(rid)

    def sort_key(rid: str) -> tuple[int, str, str]:
        r = by_id[rid]
        return (r.execution_order if r.execution_order is not None else 10**9, r.execution_stage, r.rule_id)

    ready = sorted([rid for rid, deg in indegree.items() if deg == 0], key=sort_key)
    ordered: list[str] = []
    while ready:
        rid = ready.pop(0)
        ordered.append(rid)
        for child in sorted(children[rid], key=sort_key):
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
        ready.sort(key=sort_key)

    if len(ordered) != len(by_id):
        cyclic = sorted([rid for rid, deg in indegree.items() if deg > 0])
        raise MetadataRulePolicyError("cycle détecté dans metadata_rules: " + ", ".join(cyclic))
    return [by_id[rid] for rid in ordered]


def validate_metadata_rules(rules: Iterable[MetadataRule | dict[str, Any]], *, gold_clean: bool = True) -> dict[str, Any]:
    parsed = [r if isinstance(r, MetadataRule) else MetadataRule.from_mapping(r) for r in rules]
    errors: list[str] = []
    for rule in parsed:
        errors.extend(validate_rule_pit_safety(rule, gold_clean=gold_clean))
    ordered: list[MetadataRule] = []
    try:
        ordered = build_rule_dag(parsed)
    except MetadataRulePolicyError as exc:
        errors.append(str(exc))
    return {
        "policy_version": "metadata_rules_pit_dag_v70m6",
        "rule_count": len(parsed),
        "status": "passed" if not errors else "failed",
        "errors": errors,
        "execution_order": [r.rule_id for r in ordered] if not errors else [],
        "rules": [r.to_dict() for r in parsed],
    }


def enforce_metadata_rules(rules: Iterable[MetadataRule | dict[str, Any]], *, gold_clean: bool = True) -> dict[str, Any]:
    result = validate_metadata_rules(rules, gold_clean=gold_clean)
    if result["status"] != "passed":
        raise MetadataRulePolicyError("Metadata rules PIT/DAG validation failed: " + "; ".join(result["errors"][:10]))
    return result


def load_metadata_rules(path: str | Path) -> list[MetadataRule]:
    p = Path(path)
    if not p.exists():
        return []
    raw = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    if isinstance(raw, dict):
        items = raw.get("metadata_rules") or raw.get("rules") or []
    elif isinstance(raw, list):
        items = raw
    else:
        raise MetadataRulePolicyError(f"Format metadata_rules invalide: {p}")
    return [MetadataRule.from_mapping(item) for item in items]
