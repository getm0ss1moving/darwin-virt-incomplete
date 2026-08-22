#!/usr/bin/env python3
"""Bounded member-aware cleanup for one known TickDomain task."""

from __future__ import annotations

import argparse
import importlib.util
from datetime import datetime, timezone
from pathlib import Path


RUNNER_PATH = Path(__file__).with_name("hil_tick_domain_bulk_2x.py")
SPEC = importlib.util.spec_from_file_location("hil_tick_domain_bulk_2x", RUNNER_PATH)
assert SPEC and SPEC.loader
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="member-aware TickDomain cleanup")
    parser.add_argument("--task-id", type=int, required=True)
    parser.add_argument("--app-id", type=int, required=True)
    parser.add_argument("--expected-cores", type=int, required=True)
    parser.add_argument("--api-port", type=int, default=8089)
    parser.add_argument("--report", type=Path, required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    report = {
        "schema": "darwin.tickdomain-member-cleanup.v1",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "task_id": args.task_id,
        "app_id": args.app_id,
        "expected_cores": args.expected_cores,
        "operations": [],
        "stage": "starting",
    }
    RUNNER.atomic_json(args.report, report)

    import sys_os_api

    client = sys_os_api.APIClient()
    client.set_master(target_ip="127.0.0.1", target_port=args.api_port, passwd="123")
    try:
        expected = {
            "node_count": 1,
            "task_ids": [args.task_id],
            "used_cores": args.expected_cores,
        }
        report["initial_resource"] = RUNNER.wait_snapshot(client, expected, 5.0)
        for member_id in (RUNNER.MEMBER_A, RUNNER.MEMBER_B):
            outcome, _ = RUNNER.rust_rpc(
                client,
                "tick_domain_release_member",
                task_id=args.task_id,
                member_id=member_id,
            )
            report["operations"].append(
                {
                    "operation": "tick_domain_release_member",
                    "member_id": member_id,
                    "outcome": outcome,
                }
            )
            RUNNER.atomic_json(args.report, report)
        report["resource_after_release"] = RUNNER.wait_snapshot(
            client, RUNNER.EXPECTED_ZERO, 10.0
        )
        report["uninstall_result"] = client.uninstall_app(app_id=args.app_id)
        report["final_resource"] = RUNNER.wait_snapshot(
            client, RUNNER.EXPECTED_ZERO, 5.0
        )
        report["stage"] = "passed_and_clean"
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        RUNNER.atomic_json(args.report, report)
        return 0
    except Exception as error:
        report["stage"] = "failed"
        report["error"] = repr(error)
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        RUNNER.atomic_json(args.report, report)
        return 1
    finally:
        RUNNER.close_client(client)


if __name__ == "__main__":
    raise SystemExit(main())
