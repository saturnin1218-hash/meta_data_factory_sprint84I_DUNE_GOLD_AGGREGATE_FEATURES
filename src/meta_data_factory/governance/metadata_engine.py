from __future__ import annotations

import hashlib
import json
import re
import time
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

import pandas as pd

from .metadata_rules import MetadataRule, MetadataRulePolicyError, build_rule_dag, validate_metadata_rules


class MetadataExecutionError(RuntimeError):
    """Raised when the metadata execution engine cannot safely run a rule."""


_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TEMPLATE_RE = re.compile(r"{{\s*([A-Za-z_][A-Za-z0-9_]*)\s*}}")
_ALLOWED_DATA_TYPES = {
    "float64": "float64",
    "float": "float64",
    "int64": "Int64",
    "int": "Int64",
    "integer": "Int64",
    "bool": "boolean",
    "boolean": "boolean",
    "string": "string",
    "str": "string",
    "datetime_utc": "datetime64[ns, UTC]",
    "timestamp_utc": "datetime64[ns, UTC]",
}


@dataclass(frozen=True)
class ExecutionPlan:
    policy_version: str
    rule_count: int
    execution_order: list[str]
    rule_hashes: dict[str, str]
    plan_hash: str
    materialization_groups: dict[str, list[str]]
    target_data_types: dict[str, str]
    execution_ranks: dict[str, list[str]]
    rule_execution_rank: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy_version": self.policy_version,
            "rule_count": self.rule_count,
            "execution_order": self.execution_order,
            "rule_hashes": self.rule_hashes,
            "plan_hash": self.plan_hash,
            "materialization_groups": self.materialization_groups,
            "target_data_types": self.target_data_types,
            "execution_ranks": self.execution_ranks,
            "rule_execution_rank": self.rule_execution_rank,
        }


def quote_identifier(identifier: str) -> str:
    """Return a safe SQL identifier quoted with double quotes.

    The engine accepts only simple identifiers in metadata substitutions. This
    prevents accidental SQL injection or expression smuggling through table or
    column placeholders.
    """
    if not _IDENTIFIER_RE.match(str(identifier)):
        raise MetadataExecutionError(f"Identifiant SQL non sûr: {identifier!r}")
    return '"' + str(identifier).replace('"', '""') + '"'


def render_sql_template(template: str, context: Mapping[str, str]) -> str:
    """Render a restricted Jinja-like SQL template.

    Supported syntax is deliberately tiny: `{{ name }}` placeholders are
    replaced by safely quoted identifiers from `context`. The function is not a
    free-form SQL concatenation helper; unknown placeholders and unsafe
    identifiers fail closed.
    """
    template = str(template or "")
    placeholders = set(_TEMPLATE_RE.findall(template))
    unknown = sorted(p for p in placeholders if p not in context)
    if unknown:
        raise MetadataExecutionError("Placeholders SQL inconnus: " + ", ".join(unknown))

    def repl(match: re.Match[str]) -> str:
        return quote_identifier(str(context[match.group(1)]))

    rendered = _TEMPLATE_RE.sub(repl, template)
    if "{{" in rendered or "}}" in rendered:
        raise MetadataExecutionError("Template SQL contient des marqueurs non résolus")
    return rendered


def normalise_target_data_type(dtype: str | None) -> str | None:
    if dtype is None or str(dtype).strip() == "":
        return None
    key = str(dtype).strip().lower()
    if key not in _ALLOWED_DATA_TYPES:
        raise MetadataExecutionError(f"target_data_type non supporté: {dtype!r}")
    return _ALLOWED_DATA_TYPES[key]


def cast_series(series: pd.Series, target_data_type: str | None) -> pd.Series:
    dtype = normalise_target_data_type(target_data_type)
    if dtype is None:
        return series
    if dtype == "datetime64[ns, UTC]":
        return pd.to_datetime(series, utc=True, errors="coerce")
    if dtype == "boolean":
        return series.astype("boolean")
    return series.astype(dtype)



def _compute_execution_ranks(ordered: list[MetadataRule]) -> tuple[dict[str, list[str]], dict[str, int]]:
    """Compute DAG levels so independent rules can be executed in one batch."""
    by_output = {r.output_column: r.rule_id for r in ordered}
    by_id = {r.rule_id: r for r in ordered}
    rank_by_rule: dict[str, int] = {}

    def rank(rule_id: str) -> int:
        if rule_id in rank_by_rule:
            return rank_by_rule[rule_id]
        rule = by_id[rule_id]
        derived_deps = set(rule.depends_on_rules)
        for col in rule.depends_on_columns:
            dep = by_output.get(col)
            if dep and dep != rule_id:
                derived_deps.add(dep)
        value = 1 if not derived_deps else 1 + max(rank(dep) for dep in derived_deps)
        rank_by_rule[rule_id] = value
        return value

    for r in ordered:
        rank(r.rule_id)
    order_pos = {r.rule_id: i for i, r in enumerate(ordered)}
    ranks: dict[str, list[str]] = {}
    for rid, rk in rank_by_rule.items():
        ranks.setdefault(str(rk), []).append(rid)
    for ids in ranks.values():
        ids.sort(key=lambda rid: order_pos[rid])
    return dict(sorted(ranks.items(), key=lambda kv: int(kv[0]))), rank_by_rule

def _rule_to_payload(rule: MetadataRule | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(rule, MetadataRule):
        payload = rule.to_dict()
    else:
        payload = dict(rule)
    return payload


def _stable_hash(payload: Any) -> str:
    raw = json.dumps(payload, sort_keys=True, default=str, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def build_execution_plan(rules: Iterable[MetadataRule | Mapping[str, Any]], *, gold_clean: bool = True) -> ExecutionPlan:
    """Validate rules, sort them topologically and produce deterministic hashes."""
    raw_payloads = [_rule_to_payload(r) for r in rules]
    validation = validate_metadata_rules(raw_payloads, gold_clean=gold_clean)
    if validation.get("status") != "passed":
        raise MetadataRulePolicyError("Metadata execution plan invalid: " + "; ".join(validation.get("errors", [])[:10]))
    ordered = build_rule_dag([MetadataRule.from_mapping(p) for p in raw_payloads])
    payload_by_id = {str(p.get("rule_id") or p.get("id")): p for p in raw_payloads}

    rule_hashes: dict[str, str] = {}
    materialization_groups: dict[str, list[str]] = {}
    target_data_types: dict[str, str] = {}
    ordered_ids: list[str] = []
    execution_ranks, rule_execution_rank = _compute_execution_ranks(ordered)
    for r in ordered:
        p = payload_by_id[r.rule_id]
        ordered_ids.append(r.rule_id)
        rule_hashes[r.rule_id] = _stable_hash(p)
        group = str(p.get("materialization") or p.get("execution_stage") or "gold")
        materialization_groups.setdefault(group, []).append(r.rule_id)
        dtype = normalise_target_data_type(p.get("target_data_type"))
        if dtype is not None:
            target_data_types[r.output_column] = dtype

    plan_payload = {
        "policy_version": "metadata_execution_engine_v71b",
        "execution_order": ordered_ids,
        "rule_hashes": rule_hashes,
        "materialization_groups": materialization_groups,
        "target_data_types": target_data_types,
        "execution_ranks": execution_ranks,
        "rule_execution_rank": rule_execution_rank,
    }
    return ExecutionPlan(
        policy_version="metadata_execution_engine_v71b",
        rule_count=len(raw_payloads),
        execution_order=ordered_ids,
        rule_hashes=rule_hashes,
        plan_hash=_stable_hash(plan_payload),
        materialization_groups=materialization_groups,
        target_data_types=target_data_types,
        execution_ranks=execution_ranks,
        rule_execution_rank=rule_execution_rank,
    )


def _evaluate_rule(df: pd.DataFrame, payload: Mapping[str, Any]) -> pd.Series:
    output_column = str(payload.get("output_column") or payload.get("column") or "")
    if not output_column:
        raise MetadataExecutionError("output_column manquant pendant l'exécution")
    if "literal" in payload:
        return pd.Series([payload["literal"]] * len(df), index=df.index)
    source_column = payload.get("source_column")
    if source_column:
        source_column = str(source_column)
        if source_column not in df.columns:
            raise MetadataExecutionError(f"source_column introuvable pour {output_column}: {source_column}")
        return df[source_column]
    expr = str(payload.get("pandas_expr") or "")
    if expr:
        # pandas eval is limited to current dataframe columns. It is intended for
        # deterministic arithmetic after the PIT/DAG guard has rejected future
        # windows and target/label outputs.
        return df.eval(expr, engine="python")
    expression = str(payload.get("expression") or payload.get("sql") or "")
    if expression and expression in df.columns:
        return df[expression]
    raise MetadataExecutionError(
        f"Règle {payload.get('rule_id')} non exécutable: fournir source_column, literal ou pandas_expr"
    )



def build_batched_select_sql(table_name: str, rules: Iterable[Mapping[str, Any]], execution_rank: int) -> str:
    """Build one audited SELECT for all rules in a single DAG rank."""
    safe_table = quote_identifier(table_name)
    selected: list[tuple[str, str]] = []
    for raw in rules:
        rid = str(raw.get("rule_id") or raw.get("id") or "")
        out_col = str(raw.get("output_column") or raw.get("column") or "")
        rank = int(raw.get("execution_rank") or raw.get("rank") or execution_rank)
        if rank != execution_rank:
            continue
        if not out_col:
            raise MetadataExecutionError(f"output_column manquant pour la règle {rid}")
        expr = str(raw.get("sql_expression") or raw.get("expression") or raw.get("sql") or raw.get("source_column") or "")
        if not expr and "literal" in raw:
            expr = repr(raw["literal"])
        if not expr:
            raise MetadataExecutionError(f"expression SQL manquante pour {rid or out_col}")
        selected.append((expr, out_col))
    if not selected:
        raise MetadataExecutionError(f"Aucune règle pour execution_rank={execution_rank}")
    expr_sql = ",\n            ".join(f"{expr} AS {quote_identifier(out_col)}" for expr, out_col in selected)
    return (
        "SELECT\n"
        "            source.*,\n"
        f"            {expr_sql}\n"
        f"        FROM {safe_table} AS source"
    )


def _batch_id(rule_ids: list[str], rank: int) -> str:
    return f"rank_{rank:03d}__" + _stable_hash(rule_ids)[:12]


def execute_metadata_rules_pandas_batched(
    df: pd.DataFrame,
    rules: Iterable[Mapping[str, Any]],
    *,
    gold_clean: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Execute metadata rules by DAG rank instead of one dataframe pass per rule."""
    raw_payloads = [dict(r) for r in rules]
    plan = build_execution_plan(raw_payloads, gold_clean=gold_clean)
    payload_by_id = {str(p.get("rule_id") or p.get("id")): p for p in raw_payloads}
    out = df.copy()
    execution_log: list[dict[str, Any]] = []
    rule_logs: list[dict[str, Any]] = []

    for rank_key, rule_ids in plan.execution_ranks.items():
        rank = int(rank_key)
        started = time.perf_counter()
        before = out.copy(deep=False)
        rows_in = int(len(before))
        batch_values: dict[str, pd.Series] = {}
        sql_rendered = None
        try:
            rank_rules_for_sql: list[dict[str, Any]] = []
            for rid in rule_ids:
                payload = dict(payload_by_id[rid])
                payload["execution_rank"] = rank
                rank_rules_for_sql.append(payload)
            try:
                sql_rendered = build_batched_select_sql("gold_temp", rank_rules_for_sql, rank)
            except MetadataExecutionError:
                sql_rendered = None
            for rid in rule_ids:
                payload = payload_by_id[rid]
                output_column = str(payload.get("output_column") or payload.get("column"))
                series = _evaluate_rule(before, payload)
                batch_values[output_column] = cast_series(series, payload.get("target_data_type"))
            for output_column, series in batch_values.items():
                out[output_column] = series
        except Exception as exc:  # noqa: BLE001
            execution_log.append({
                "batch_id": _batch_id(rule_ids, rank),
                "execution_rank": rank,
                "rule_ids": rule_ids,
                "rule_count": len(rule_ids),
                "status": "failed",
                "error": str(exc),
                "duration_sec": round(time.perf_counter() - started, 6),
                "rows_in": rows_in,
                "rows_out": int(len(out)),
                "sql_hash": _stable_hash(sql_rendered) if sql_rendered is not None else None,
            })
            raise

        batch_id = _batch_id(rule_ids, rank)
        execution_log.append({
            "batch_id": batch_id,
            "execution_rank": rank,
            "rule_ids": rule_ids,
            "rule_count": len(rule_ids),
            "status": "passed",
            "duration_sec": round(time.perf_counter() - started, 6),
            "rows_in": rows_in,
            "rows_out": int(len(out)),
            "sql_hash": _stable_hash(sql_rendered) if sql_rendered is not None else None,
            "sql_rendered": sql_rendered,
        })
        for rid in rule_ids:
            payload = payload_by_id[rid]
            output_column = str(payload.get("output_column") or payload.get("column"))
            rule_logs.append({
                "rule_id": rid,
                "output_column": output_column,
                "execution_rank": rank,
                "batch_id": batch_id,
                "status": "passed",
                "rows_in": rows_in,
                "rows_out": int(len(out)),
                "null_count": int(out[output_column].isna().sum()),
                "null_ratio": float(out[output_column].isna().mean()) if len(out) else 0.0,
                "dtype": str(out[output_column].dtype),
                "rule_hash": plan.rule_hashes.get(rid),
            })

    report = {
        "policy_version": "metadata_execution_engine_v71b",
        "status": "passed",
        "execution_mode": "batched_by_dag_rank",
        "query_count": len(execution_log),
        "rule_count": plan.rule_count,
        "query_reduction_ratio": (plan.rule_count / len(execution_log)) if execution_log else None,
        "plan": plan.to_dict(),
        "execution_log": execution_log,
        "rule_execution_log": rule_logs,
        "idempotence_hash": _stable_hash({
            "input_columns": list(df.columns),
            "input_rows": int(len(df)),
            "plan_hash": plan.plan_hash,
            "output_columns": list(out.columns),
            "execution_mode": "batched_by_dag_rank",
        }),
    }
    return out, report

def execute_metadata_rules_pandas(
    df: pd.DataFrame,
    rules: Iterable[Mapping[str, Any]],
    *,
    gold_clean: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Execute typed metadata rules deterministically on a pandas dataframe.

    This is deliberately conservative: SQL is rendered/logged by the safe
    renderer, while execution supports `source_column`, `literal` and
    `pandas_expr` arithmetic. More backends can be added behind the same plan
    contract without changing governance semantics.
    """
    raw_payloads = [dict(r) for r in rules]
    plan = build_execution_plan(raw_payloads, gold_clean=gold_clean)
    payload_by_id = {str(p.get("rule_id") or p.get("id")): p for p in raw_payloads}
    out = df.copy()
    execution_log: list[dict[str, Any]] = []

    for rule_id in plan.execution_order:
        payload = payload_by_id[rule_id]
        output_column = str(payload.get("output_column") or payload.get("column"))
        started = time.perf_counter()
        rows_in = int(len(out))
        status = "passed"
        error = None
        sql_rendered = None
        try:
            if payload.get("sql_template"):
                sql_rendered = render_sql_template(str(payload["sql_template"]), payload.get("template_context") or {})
            series = _evaluate_rule(out, payload)
            out[output_column] = cast_series(series, payload.get("target_data_type"))
        except Exception as exc:  # noqa: BLE001 - captured into execution log before re-raising
            status = "failed"
            error = str(exc)
            execution_log.append({
                "rule_id": rule_id,
                "output_column": output_column,
                "status": status,
                "error": error,
                "duration_sec": round(time.perf_counter() - started, 6),
                "rows_in": rows_in,
                "rows_out": int(len(out)),
                "rule_hash": plan.rule_hashes.get(rule_id),
                "sql_hash": _stable_hash(sql_rendered) if sql_rendered is not None else None,
            })
            raise
        execution_log.append({
            "rule_id": rule_id,
            "output_column": output_column,
            "status": status,
            "duration_sec": round(time.perf_counter() - started, 6),
            "rows_in": rows_in,
            "rows_out": int(len(out)),
            "null_count": int(out[output_column].isna().sum()),
            "null_ratio": float(out[output_column].isna().mean()) if len(out) else 0.0,
            "dtype": str(out[output_column].dtype),
            "rule_hash": plan.rule_hashes.get(rule_id),
            "sql_hash": _stable_hash(sql_rendered) if sql_rendered is not None else None,
        })

    report = {
        "policy_version": "metadata_execution_engine_v71b",
        "status": "passed",
        "execution_mode": "sequential_rule_by_rule",
        "query_count": plan.rule_count,
        "plan": plan.to_dict(),
        "execution_log": execution_log,
        "idempotence_hash": _stable_hash({
            "input_columns": list(df.columns),
            "input_rows": int(len(df)),
            "plan_hash": plan.plan_hash,
            "output_columns": list(out.columns),
        }),
    }
    return out, report
