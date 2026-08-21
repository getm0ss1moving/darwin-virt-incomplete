#!/usr/bin/env python3
"""Compare TickDomain bulk with an equal-work generic single-task baseline.

This is a workload baseline, not a claim about two independent spatial tasks.
The baseline DPK must be derived with build_merged_baseline_dpk.py.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import time
from pathlib import Path


RUNNER_PATH = Path(__file__).with_name("hil_tick_domain_bulk_2x.py")
SPEC = importlib.util.spec_from_file_location("bulk_runner", RUNNER_PATH)
assert SPEC and SPEC.loader
BULK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BULK)


def merged_window(inputs: dict[str, list[list[int]]]) -> list[list[int]]:
    return [
        sorted(set(inputs[BULK.MEMBER_A][index] + inputs[BULK.MEMBER_B][index]))
        for index in range(len(inputs[BULK.MEMBER_A]))
    ]


def run_merged(client, task_id: int, inputs: dict[str, list[list[int]]]) -> dict:
    started = time.perf_counter_ns()
    outputs = []
    spk_ids = []
    for tick in merged_window(inputs):
        ready, _ = BULK.rust_rpc(
            client,
            "task_input_spike",
            json.dumps([tick], separators=(",", ":")).encode("utf-8"),
            task_id=task_id,
        )
        spk_id = int(ready["spk_id"])
        _, body = BULK.rust_rpc(
            client,
            "task_output_spike",
            task_id=task_id,
            data_id=spk_id,
        )
        outputs.extend(BULK.canonical(json.loads(body.decode("utf-8"))))
        spk_ids.append(spk_id)
    return {
        "duration_ms": (time.perf_counter_ns() - started) / 1e6,
        "outputs": outputs,
        "spk_count": len(spk_ids),
        "input_digest": BULK.stream_digest(merged_window(inputs)),
    }


def merge_member_outputs(outputs: dict[str, list[list[int]]]) -> list[list[int]]:
    if len(outputs[BULK.MEMBER_A]) != len(outputs[BULK.MEMBER_B]):
        raise AssertionError("candidate member output lengths differ")
    return [
        sorted(set(left + right))
        for left, right in zip(outputs[BULK.MEMBER_A], outputs[BULK.MEMBER_B])
    ]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="merged single-task baseline HIL")
    parser.add_argument("--candidate-dpk", type=Path, required=True)
    parser.add_argument("--merged-dpk", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--api-port", type=int, default=8089)
    parser.add_argument("--candidate-model-path", default="config/tickdomain-fanout-twin")
    parser.add_argument("--merged-model-path", default="config/merged-baseline")
    parser.add_argument("--offset", nargs=3, type=int, default=[0, 0, 1])
    parser.add_argument("--window", type=int, default=16)
    parser.add_argument("--expected-cores", type=int, default=194)
    return parser.parse_args()


def deploy(client, dpk: Path, model_path: str, offset: list[int], expected_cores: int):
    app_id, _ = client.install_app(dpkfile=str(dpk), board_id=0)
    task_id = int(
        client.task_create(
            app_id=app_id,
            model_path=model_path,
            offset=offset,
            tick_len=1,
            global_neuron_id_map={
                value: value
                for value in list(range(0, 1025)) + [4097, *range(8192, 9217), 12289]
            },
        )
    )
    BULK.wait_snapshot(
        client,
        {"node_count": 1, "task_ids": [task_id], "used_cores": expected_cores},
        30.0,
    )
    if client.task_set_tick_len(1, task_id=task_id, app_id=app_id) != 0:
        raise RuntimeError("task_set_tick_len READY fence failed")
    return int(app_id), task_id


def main() -> int:
    args = parse_args()
    if args.window <= 0 or args.window > 64:
        raise SystemExit("window must be within 1..=64")
    report = {
        "schema": "darwin.merged-input-baseline-hil.v1",
        "baseline": "one generic task with union input and equal total events",
        "candidate": "one TickDomain physical task with two logical members",
        "window": args.window,
        "status": "starting",
        "hardware_window": {"writes": 0, "max_write_operations": 64},
    }
    BULK.atomic_json(args.report, report)
    import sys_os_api

    client = sys_os_api.APIClient()
    client.set_master(target_ip="127.0.0.1", target_port=args.api_port, passwd="123")
    candidate_app = candidate_task = merged_app = merged_task = None
    try:
        if BULK.snapshot(client) != BULK.EXPECTED_ZERO:
            raise RuntimeError("preflight requires 1 node / 0 task / 0 core")
        inputs = BULK.member_window(args.window)
        candidate_app, candidate_task = deploy(
            client, args.candidate_dpk, args.candidate_model_path, args.offset, args.expected_cores
        )
        budget = BULK.HardwareBudget(report, args.report)
        candidate = BULK.run_bulk(client, budget, candidate_task, inputs)
        candidate["combined_outputs"] = merge_member_outputs(candidate["outputs"])
        candidate_events = sum(len(tick) for ticks in inputs.values() for tick in ticks)
        candidate["input_event_count"] = candidate_events
        BULK.rust_rpc(client, "tick_domain_release_member", task_id=candidate_task, member_id=BULK.MEMBER_A)
        BULK.rust_rpc(client, "tick_domain_release_member", task_id=candidate_task, member_id=BULK.MEMBER_B)
        client.uninstall_app(app_id=candidate_app)
        BULK.wait_snapshot(client, BULK.EXPECTED_ZERO, 10.0)
        candidate_app = candidate_task = None
        merged_app, merged_task = deploy(
            client, args.merged_dpk, args.merged_model_path, args.offset, args.expected_cores
        )
        merged = run_merged(client, merged_task, inputs)
        merged["input_event_count"] = candidate_events
        if merged["outputs"] != candidate["combined_outputs"]:
            raise AssertionError("merged baseline output differs from candidate combined output")
        BULK.rust_rpc(client, "task_release", task_id=merged_task)
        client.uninstall_app(app_id=merged_app)
        BULK.wait_snapshot(client, BULK.EXPECTED_ZERO, 10.0)
        merged_app = merged_task = None
        report.update(
            status="passed_and_clean",
            different_member_inputs=True,
            equal_total_input_events=True,
            candidate=candidate,
            merged=merged,
            speedup=merged["duration_ms"] / candidate["duration_ms"],
        )
        BULK.atomic_json(args.report, report)
        return 0
    except Exception as error:
        report.update(status="failed", error=repr(error))
        BULK.atomic_json(args.report, report)
        return 1
    finally:
        if candidate_task is not None and candidate_app is not None:
            try:
                BULK.rust_rpc(client, "tick_domain_release_member", task_id=candidate_task, member_id=BULK.MEMBER_A)
                BULK.rust_rpc(client, "tick_domain_release_member", task_id=candidate_task, member_id=BULK.MEMBER_B)
                client.uninstall_app(app_id=candidate_app)
            except Exception:
                pass
        if merged_task is not None and merged_app is not None:
            try:
                BULK.rust_rpc(client, "task_release", task_id=merged_task)
                client.uninstall_app(app_id=merged_app)
            except Exception:
                pass
        BULK.close_client(client)


if __name__ == "__main__":
    raise SystemExit(main())
