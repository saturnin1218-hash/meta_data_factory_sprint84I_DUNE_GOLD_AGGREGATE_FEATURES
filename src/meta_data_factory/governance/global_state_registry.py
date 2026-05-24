from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class GlobalStageState:
    """Persistent state for one global orchestrator stage.

    The registry is intentionally JSON-first so it can be audited outside Python.
    It prevents downstream stages from guessing which Silver root is current.
    """

    name: str
    status: str
    input_root: str | None = None
    output_root: str | None = None
    date_tokens: list[str] = field(default_factory=list)
    artifacts: list[str] = field(default_factory=list)
    reliability: str = "core"
    degraded_reasons: list[str] = field(default_factory=list)
    guards: dict[str, Any] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "status": self.status,
            "input_root": self.input_root,
            "output_root": self.output_root,
            "date_tokens": list(self.date_tokens),
            "artifacts": list(self.artifacts),
            "reliability": self.reliability,
            "degraded_reasons": list(self.degraded_reasons),
            "guards": dict(self.guards),
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "GlobalStageState":
        return cls(
            name=str(payload.get("name", "unknown")),
            status=str(payload.get("status", "unknown")),
            input_root=payload.get("input_root"),
            output_root=payload.get("output_root"),
            date_tokens=[str(x) for x in payload.get("date_tokens", [])],
            artifacts=[str(x) for x in payload.get("artifacts", [])],
            reliability=str(payload.get("reliability", "core")),
            degraded_reasons=[str(x) for x in payload.get("degraded_reasons", [])],
            guards=dict(payload.get("guards", {})),
            metadata=dict(payload.get("metadata", {})),
        )


@dataclass
class GlobalStateRegistry:
    """Authoritative state handoff for global-cross-exchange-e2e.

    current_global_root and current_date_tokens are updated only by register_stage().
    Downstream stages should read from this object instead of reconstructing roots.
    """

    command: str
    symbol: str
    interval: str
    start: str
    end: str
    requested_date_tokens: list[str]
    current_global_root: str | None = None
    current_date_tokens: list[str] = field(default_factory=list)
    stages: dict[str, GlobalStageState] = field(default_factory=dict)
    gold_ready: bool = False
    global_status: str = "initialized"
    source_reliability: dict[str, str] = field(default_factory=dict)
    feature_domains: dict[str, list[str]] = field(default_factory=dict)
    warnings: list[dict[str, Any]] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)

    def register_stage(
        self,
        *,
        name: str,
        status: str,
        output_root: str | None,
        date_tokens: list[str],
        input_root: str | None = None,
        artifacts: list[str] | None = None,
        reliability: str = "core",
        degraded_reasons: list[str] | None = None,
        guards: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
        advances_current: bool = True,
    ) -> GlobalStageState:
        stage = GlobalStageState(
            name=name,
            status=status,
            input_root=input_root,
            output_root=output_root,
            date_tokens=[str(x) for x in date_tokens],
            artifacts=list(artifacts or []),
            reliability=reliability,
            degraded_reasons=list(degraded_reasons or []),
            guards=dict(guards or {}),
            metadata=dict(metadata or {}),
        )
        self.stages[name] = stage
        if advances_current and status in {"ok", "partial", "degraded"} and output_root:
            self.current_global_root = output_root
            self.current_date_tokens = [str(x) for x in date_tokens]
        self._refresh_status()
        return stage

    def mark_gold_ready(self, ready: bool, reason: str | None = None) -> None:
        self.gold_ready = bool(ready)
        if not ready and reason:
            self.warnings.append({"type": "gold_not_ready", "reason": reason})
        self._refresh_status()

    def add_error(self, error_type: str, message: str, **extra: Any) -> None:
        self.errors.append({"type": error_type, "message": message, **extra})
        self._refresh_status()

    def add_warning(self, warning_type: str, message: str, **extra: Any) -> None:
        self.warnings.append({"type": warning_type, "message": message, **extra})
        self._refresh_status()

    def require_current_root(self) -> str:
        if not self.current_global_root:
            raise RuntimeError("GlobalStateRegistry has no current_global_root; a stage did not register its output.")
        return self.current_global_root

    def _refresh_status(self) -> None:
        if self.errors:
            self.global_status = "error"
            return
        statuses = {stage.status for stage in self.stages.values()}
        if "error" in statuses:
            self.global_status = "error"
        elif "partial" in statuses or "degraded" in statuses:
            self.global_status = "degraded"
        elif statuses and statuses <= {"ok", "skipped"}:
            self.global_status = "ok"
        else:
            self.global_status = "initialized"

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": "global_state_registry_v1",
            "command": self.command,
            "symbol": self.symbol,
            "interval": self.interval,
            "start": self.start,
            "end": self.end,
            "requested_date_tokens": list(self.requested_date_tokens),
            "current_global_root": self.current_global_root,
            "current_date_tokens": list(self.current_date_tokens),
            "gold_ready": self.gold_ready,
            "global_status": self.global_status,
            "source_reliability": dict(self.source_reliability),
            "feature_domains": dict(self.feature_domains),
            "stages": {name: stage.to_dict() for name, stage in self.stages.items()},
            "warnings": list(self.warnings),
            "errors": list(self.errors),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "GlobalStateRegistry":
        reg = cls(
            command=str(payload.get("command", "global-cross-exchange-e2e")),
            symbol=str(payload.get("symbol", "")),
            interval=str(payload.get("interval", "")),
            start=str(payload.get("start", "")),
            end=str(payload.get("end", "")),
            requested_date_tokens=[str(x) for x in payload.get("requested_date_tokens", [])],
            current_global_root=payload.get("current_global_root"),
            current_date_tokens=[str(x) for x in payload.get("current_date_tokens", [])],
            gold_ready=bool(payload.get("gold_ready", False)),
            global_status=str(payload.get("global_status", "initialized")),
            source_reliability=dict(payload.get("source_reliability", {})),
            feature_domains=dict(payload.get("feature_domains", {})),
            warnings=list(payload.get("warnings", [])),
            errors=list(payload.get("errors", [])),
        )
        reg.stages = {name: GlobalStageState.from_dict(stage) for name, stage in dict(payload.get("stages", {})).items()}
        return reg

    def write(self, path: str | Path) -> Path:
        out = Path(path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(self.to_dict(), ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        return out

    @classmethod
    def read(cls, path: str | Path) -> "GlobalStateRegistry":
        return cls.from_dict(json.loads(Path(path).read_text(encoding="utf-8")))


def default_source_reliability() -> dict[str, str]:
    return {
        "binance": "core",
        "alfred": "core_pit_vintage",
        "fred": "proxy_pit",
        "defillama": "contextual_backfill",
        "yfinance": "best_effort_degraded_allowed",
        "dune": "query_lineage_required",
        "deribit_history": "core_options_history",
        "deribit_live": "snapshot_contextual",
        "bybit": "cross_exchange_context",
        "okx_safe": "safe_cross_exchange_context",
        "dia": "disabled_from_production",
    }
