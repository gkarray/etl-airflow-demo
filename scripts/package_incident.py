"""Assemble a single structured incident_packet.json from Airflow logs, callbacks, and dbt output."""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", required=True)
    parser.add_argument("--dbt-dir", required=True, type=Path)
    parser.add_argument("--events-dir", required=True, type=Path)
    parser.add_argument("--airflow-log", required=True, type=Path)
    parser.add_argument("--exit-code", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    callback_events = []
    if args.events_dir.exists():
        for p in sorted(args.events_dir.glob("*.json")):
            try:
                callback_events.append(json.loads(p.read_text(encoding="utf-8")))
            except Exception:
                pass

    dbt_run_results = None
    rr_path = args.dbt_dir / "target" / "run_results.json"
    if rr_path.exists():
        try:
            dbt_run_results = json.loads(rr_path.read_text(encoding="utf-8"))
        except Exception:
            pass

    log_tail = ""
    if args.airflow_log.exists():
        lines = args.airflow_log.read_text(encoding="utf-8", errors="replace").splitlines()
        log_tail = "\n".join(lines[-250:])

    packet = {
        "schema_version": "1.0",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "status": "success" if args.exit_code == 0 else "failed",
        "exit_code": args.exit_code,
        "scenario_requested": args.scenario,
        "github": {
            "airflow_repo": os.environ.get("GITHUB_REPOSITORY", ""),
            "airflow_ref": os.environ.get("GITHUB_REF_NAME", ""),
            "airflow_sha": os.environ.get("GITHUB_SHA", ""),
            "dbt_repo": os.environ.get("DBT_REPO", ""),
            "dbt_ref": os.environ.get("DBT_REF", "main"),
            "run_id": os.environ.get("GITHUB_RUN_ID", ""),
            "run_url": (
                f"https://github.com/{os.environ.get('GITHUB_REPOSITORY', '')}"
                f"/actions/runs/{os.environ.get('GITHUB_RUN_ID', '')}"
                if os.environ.get("GITHUB_RUN_ID")
                else ""
            ),
        },
        "callback_events": callback_events,
        "dbt_run_results": dbt_run_results,
        "airflow_log_tail": log_tail,
    }

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(packet, indent=2), encoding="utf-8")
    print(f"Wrote incident packet to {args.output} (status={packet['status']})")


if __name__ == "__main__":
    main()
