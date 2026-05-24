#!/usr/bin/env python
import argparse
import json
from pathlib import Path
try:
    import yaml
except ImportError:
    raise SystemExit("Installe pyyaml : pip install pyyaml")

REQUIRED_METRICS = [
    "bridge_flows_by_route", "bridge_chain_netflow", "dominant_destination_chain",
    "stablecoin_supply_by_chain_token", "stablecoin_supply_chain_total",
    "stablecoin_transfer_volume", "stablecoin_velocity",
    "defi_lending_events", "defi_lending_protocol_summary", "defi_lending_global_stress",
]
REQUIRED_SQL_FILES = [m + ".sql" for m in REQUIRED_METRICS]
REQUIRED_FEATURES = [
    "bridge_inflow_usd", "bridge_outflow_usd", "net_bridge_flow_usd",
    "stablecoin_total_supply_usd", "stablecoin_growth_rate_1d", "stablecoin_velocity",
    "defi_borrow_event_count", "defi_liquidation_event_count", "defi_leverage_stress_score_proxy",
]

def load_yaml(p):
    with open(p, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=".")
    ap.add_argument("--raw-root", default=None)
    ap.add_argument("--bronze-root", default=None)
    ap.add_argument("--silver-root", default=None)
    args = ap.parse_args()
    root = Path(args.root).resolve()
    report = {"checks": {}}

    dm = root / "config" / "dune" / "dune_metrics.yml"
    if dm.exists():
        txt = json.dumps(load_yaml(dm), default=str)
        miss = [x for x in REQUIRED_METRICS if x not in txt]
        report["checks"]["dune_metrics"] = {"status": "ok" if not miss else "missing_metrics", "missing": miss}
    else:
        report["checks"]["dune_metrics"] = {"status": "missing_file"}

    sql_root = root / "config" / "dune" / "sql"
    miss_sql = [x for x in REQUIRED_SQL_FILES if not (sql_root / x).exists()]
    report["checks"]["sql_files"] = {"status": "ok" if not miss_sql else "missing_sql", "missing": miss_sql}

    fr = root / "feature_registry.yml"
    if fr.exists():
        txt = json.dumps(load_yaml(fr), default=str)
        miss = [x for x in REQUIRED_FEATURES if x not in txt]
        report["checks"]["feature_registry"] = {"status": "ok" if not miss else "missing_features", "missing": miss}
    else:
        report["checks"]["feature_registry"] = {"status": "missing_file"}

    rc = root / "raw_data_catalog.yml"
    if rc.exists():
        txt = json.dumps(load_yaml(rc), default=str).lower()
        miss = [x for x in ["bridge", "stablecoin", "defi"] if x not in txt]
        report["checks"]["raw_data_catalog"] = {"status": "ok" if not miss else "missing_keywords", "missing": miss}
    else:
        report["checks"]["raw_data_catalog"] = {"status": "missing_file"}

    report["checks"]["code_presence"] = {
        "status": "ok" if (root / "run.py").exists() and (root / "meta_data_factory").exists() else "missing_core_code"
    }

    failed = [k for k,v in report["checks"].items() if v["status"] != "ok"]
    report["summary"] = {"global_status": "OK" if not failed else "FAILED", "failed_checks": failed}
    (root / "sprint84B_e2e_validation_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    print("\nSPRINT 84B E2E VALIDATION")
    for k,v in report["checks"].items():
        print(f"{k}: {v['status']}")
    print("GLOBAL STATUS:", report["summary"]["global_status"])
    return 0 if not failed else 2

if __name__ == "__main__":
    raise SystemExit(main())
