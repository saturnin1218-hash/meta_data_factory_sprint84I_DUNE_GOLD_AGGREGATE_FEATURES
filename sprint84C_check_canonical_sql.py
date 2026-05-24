#!/usr/bin/env python
import argparse
import json
from pathlib import Path

REQUIRED_SQL_FILES = [
    "bridge_flows_by_route.sql",
    "bridge_chain_netflow.sql",
    "dominant_destination_chain.sql",
    "stablecoin_supply_by_chain_token.sql",
    "stablecoin_supply_chain_total.sql",
    "stablecoin_transfer_volume.sql",
    "stablecoin_velocity.sql",
    "defi_lending_events.sql",
    "defi_lending_protocol_summary.sql",
    "defi_lending_global_stress.sql",
]

REQUIRED_TOKENS = ["{{start_date}}", "{{end_date}}", "{{granularity}}"]
REQUIRED_OUTPUTS = ["timestamp", "metric_name", "asset", "chain", "value", "unit", "granularity"]

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", default=".")
    args = p.parse_args()
    root = Path(args.root)
    sql_root = root / "config" / "dune" / "sql"

    report = {"files": {}, "summary": {}}
    failed = []

    for fname in REQUIRED_SQL_FILES:
        path = sql_root / fname
        item = {"exists": path.exists(), "missing_tokens": [], "missing_outputs": []}
        if not path.exists():
            failed.append(fname)
            report["files"][fname] = item
            continue

        txt = path.read_text(encoding="utf-8").lower()
        for tok in REQUIRED_TOKENS:
            if tok.lower() not in txt:
                item["missing_tokens"].append(tok)
        for col in REQUIRED_OUTPUTS:
            if col.lower() not in txt:
                item["missing_outputs"].append(col)

        if item["missing_tokens"] or item["missing_outputs"]:
            failed.append(fname)
        report["files"][fname] = item

    report["summary"] = {"status": "OK" if not failed else "FAILED", "failed_files": failed}
    out = root / "sprint84C_canonical_sql_check_report.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report["summary"], indent=2))
    return 0 if not failed else 2

if __name__ == "__main__":
    raise SystemExit(main())
