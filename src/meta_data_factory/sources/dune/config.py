from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .schemas import DUNE_CORE_METRICS, DuneMetricConfig


class DuneConfigError(RuntimeError):
    pass


def _load_yaml_or_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise DuneConfigError(f"Configuration Dune introuvable: {path}")
    text = path.read_text(encoding="utf-8")
    if path.suffix.lower() == ".json":
        data = json.loads(text)
    else:
        try:
            import yaml  # type: ignore
        except Exception as exc:  # pragma: no cover - depends on env
            raise DuneConfigError("PyYAML est requis pour lire config/dune/dune_metrics.yml") from exc
        data = yaml.safe_load(text) or {}
    if not isinstance(data, dict):
        raise DuneConfigError(f"Configuration Dune invalide: {path}")
    return data


def _as_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y", "on"}
    return default


def _as_tuple(value: Any) -> tuple[str, ...]:
    if value in (None, ""):
        return ()
    if isinstance(value, str):
        return tuple(x.strip() for x in value.split(",") if x.strip())
    if isinstance(value, list):
        return tuple(str(x).strip() for x in value if str(x).strip())
    raise DuneConfigError(f"economic_identity_key invalide: {value!r}")


def _resolve_sql_path(raw: dict[str, Any], metric_name: str, config_path: Path) -> str:
    # Backward compatible with older configs (sql_path) and Sprint84 configs (sql_file).
    sql_path_raw = raw.get("sql_path")
    sql_file_raw = raw.get("sql_file")
    if sql_path_raw not in (None, ""):
        candidate = Path(str(sql_path_raw))
    elif sql_file_raw not in (None, ""):
        candidate = Path(str(sql_file_raw))
        if not candidate.is_absolute() and len(candidate.parts) == 1:
            candidate = config_path.parent / "sql" / candidate
    else:
        candidate = Path("config/dune/sql") / f"{metric_name}.sql"
    return candidate.as_posix()


def load_dune_config(config_path: str | Path = "config/dune/dune_metrics.yml") -> dict[str, DuneMetricConfig]:
    path = Path(config_path)
    data = _load_yaml_or_json(path)
    root = data.get("dune", data)
    metrics = root.get("metrics")
    if not isinstance(metrics, dict) or not metrics:
        raise DuneConfigError("La config Dune doit contenir une section metrics non vide.")
    defaults = root.get("defaults", {}) if isinstance(root.get("defaults", {}), dict) else {}
    out: dict[str, DuneMetricConfig] = {}
    for metric, raw in metrics.items():
        if not isinstance(raw, dict):
            raise DuneConfigError(f"Config métrique Dune invalide: {metric}")
        metric_name = str(metric)
        sql_path = _resolve_sql_path(raw, metric_name, path)
        qid_raw = raw.get("query_id")
        query_id = int(qid_raw) if qid_raw not in (None, "", 0, "0") else None
        raw_outputs = raw.get("output_metrics")
        if raw_outputs is None:
            output_metrics = (metric_name,)
        elif isinstance(raw_outputs, str):
            output_metrics = tuple(x.strip() for x in raw_outputs.split(",") if x.strip())
        elif isinstance(raw_outputs, list):
            output_metrics = tuple(str(x) for x in raw_outputs)
        else:
            raise DuneConfigError(f"output_metrics invalide pour {metric_name}: {raw_outputs!r}")
        out[metric_name] = DuneMetricConfig(
            metric=metric_name,
            query_id=query_id,
            sql_path=sql_path,
            granularity=str(raw.get("granularity", defaults.get("granularity", "1h"))),
            publication_lag=str(raw.get("publication_lag", defaults.get("publication_lag", "4h"))),
            tolerance=str(raw.get("tolerance", defaults.get("tolerance", "48h"))),
            unit=raw.get("unit"),
            performance=(None if raw.get("performance", defaults.get("performance")) in (None, "", "default", "auto") else str(raw.get("performance", defaults.get("performance")))),
            description=raw.get("description"),
            output_metrics=output_metrics,
            block=raw.get("block", defaults.get("block")),
            layer=raw.get("layer", defaults.get("layer")),
            domain=raw.get("domain", defaults.get("domain")),
            family=raw.get("family", defaults.get("family")),
            status=str(raw.get("status", defaults.get("status", "active"))),
            cost_tier=raw.get("cost_tier", defaults.get("cost_tier")),
            economic_identity=raw.get("economic_identity", defaults.get("economic_identity")),
            economic_identity_key=_as_tuple(raw.get("economic_identity_key", defaults.get("economic_identity_key"))),
            gold_eligible=_as_bool(raw.get("gold_eligible", defaults.get("gold_eligible")), True),
            ml_feature_allowed=_as_bool(raw.get("ml_feature_allowed", defaults.get("ml_feature_allowed")), True),
        )
    return out


def select_metrics(config: dict[str, DuneMetricConfig], requested: list[str] | None) -> list[DuneMetricConfig]:
    names = requested or sorted(DUNE_CORE_METRICS & set(config.keys())) or sorted(config.keys())
    missing = [m for m in names if m not in config]
    if missing:
        raise DuneConfigError(f"Métriques Dune absentes de la config: {missing}")
    return [config[m] for m in names]
