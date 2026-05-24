from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path


class DuneSqlError(RuntimeError):
    pass


@dataclass(frozen=True)
class LocalSql:
    metric: str
    path: Path
    sql: str
    query_hash: str


def load_sql(metric: str, sql_path: str | Path) -> LocalSql:
    path = Path(sql_path)
    if not path.exists():
        raise DuneSqlError(f"SQL Dune introuvable pour {metric}: {path}")
    sql = path.read_text(encoding="utf-8").strip()
    if not sql:
        raise DuneSqlError(f"SQL Dune vide pour {metric}: {path}")
    query_hash = hashlib.sha256(sql.encode("utf-8")).hexdigest()
    return LocalSql(metric=metric, path=path, sql=sql, query_hash=query_hash)


def _canonical_output_granularity(granularity: str) -> str:
    g = str(granularity).strip().lower()
    if g in {"hour", "1h"}:
        return "1h"
    if g in {"day", "1d"}:
        return "1d"
    return g


def _sql_date_trunc_granularity(granularity: str) -> str:
    # Dune/Trino date_trunc accepts units like hour/day, not arbitrary windows like 4h.
    g = str(granularity).strip().lower()
    if g.endswith("h") and g[:-1].isdigit():
        return "hour"
    if g in {"hour", "1h"}:
        return "hour"
    if g in {"day", "1d"}:
        return "day"
    return g


def _replace_multihour_date_trunc(sql: str, granularity: str) -> str:
    # Support canonical pipeline granularities such as 4h while preserving SQL compatibility.
    # It rewrites date_trunc('{{granularity}}', block_time) into a deterministic 4-hour bucket.
    import re

    g = str(granularity).strip().lower()
    if not (g.endswith("h") and g[:-1].isdigit() and int(g[:-1]) > 1):
        return sql
    hours = int(g[:-1])

    pattern = re.compile(r"date_trunc\(\s*'\{\{granularity\}\}'\s*,\s*([A-Za-z_][A-Za-z0-9_\.]*)\s*\)", re.IGNORECASE)

    def repl(match: re.Match[str]) -> str:
        expr = match.group(1)
        return (
            f"date_add('hour', {hours} * CAST(floor(hour({expr}) / {hours}) AS integer), "
            f"date_trunc('day', {expr}))"
        )

    return pattern.sub(repl, sql)


def render_sql(sql: str, *, start: str, end: str, granularity: str) -> str:
    # Compatible avec SQL direct: on remplace les tokens locaux sans dépendre des paramètres Dune UI.
    # granularity est la granularité canonique pipeline (1h/4h/1d) ou SQL Dune (hour/day).
    output_granularity = _canonical_output_granularity(granularity)
    sql_granularity = _sql_date_trunc_granularity(granularity)
    rendered = _replace_multihour_date_trunc(sql, output_granularity)
    return (
        rendered.replace("{{start_date}}", start)
        .replace("{{end_date}}", end)
        .replace("{{granularity}}", sql_granularity)
        .replace("{{output_granularity}}", output_granularity)
        .replace(":start_date", f"TIMESTAMP '{start}'")
        .replace(":end_date", f"TIMESTAMP '{end}'")
    )
