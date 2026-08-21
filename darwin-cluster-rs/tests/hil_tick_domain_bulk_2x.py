#!/usr/bin/env python3
"""Hard HIL gate for >=2x two-replica TickDomain throughput.

The serial baseline and bulk candidate use the same resident joint physical
task, the same two logical member streams and the same reset boundary.  Member
A and B deliberately receive different inputs.  The candidate is accepted only
when outputs are bit-exact and both aggregate and largest-window speedup are at
least 2.0x.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence


EXPECTED_ZERO = {"node_count": 1, "task_ids": [], "used_cores": 0}
MAX_HARDWARE_WRITES = 64
MEMBER_A = "fanout-a"
MEMBER_B = "fanout-b"


def atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.write_text(
        json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, path)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def percentile(values: Sequence[float], quantile: float) -> float:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        raise ValueError("percentile requires samples")
    position = (len(ordered) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    weight = position - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def latency_summary(values: Sequence[float]) -> dict[str, float]:
    samples = [float(value) for value in values]
    if not samples:
        raise ValueError("latency summary requires samples")
    return {
        "mean_ms": statistics.fmean(samples),
        "p50_ms": percentile(samples, 0.50),
        "p95_ms": percentile(samples, 0.95),
        "min_ms": min(samples),
        "max_ms": max(samples),
    }


def member_window(window: int) -> dict[str, list[list[int]]]:
    if window <= 0:
        raise ValueError("window must be positive")
    return {
        MEMBER_A: [[0, 1024] for _ in range(window)],
        MEMBER_B: [
            [8192, 9216] if epoch % 2 == 0 else []
            for epoch in range(window)
        ],
    }


def canonical(ticks: Any) -> list[list[int]]:
    return [sorted(int(value) for value in tick) for tick in ticks]


def stream_digest(ticks: Sequence[Sequence[int]]) -> str:
    wire = json.dumps(ticks, separators=(",", ":"), sort_keys=False).encode("ascii")
    return hashlib.sha256(wire).hexdigest()


def close_client(client: Any) -> None:
    try:
        client.poller.unregister(client._zmq_socket)
    except (AttributeError, KeyError):
        pass
    try:
        client._zmq_socket.close(linger=0)
        client._context.term()
    except AttributeError:
        pass


def rust_rpc(client: Any, api_name: str, body: bytes = b"", **kwargs: Any) -> tuple[dict, bytes]:
    from sys_os_api.api.base import APIProtocol

    protocol = APIProtocol(api_name)
    protocol.add_args(**kwargs)
    if body:
        protocol.add_body_segment(body, len(body))
    head, response_body = client._rpc_call(protocol)
    result = head.get("args", {})
    if result.get("status") != 0:
        raise RuntimeError(f"{api_name} failed: {result}")
    return result, response_body


def snapshot(client: Any) -> dict[str, Any]:
    cluster = client.clst_hal({"get_resource_type": 8, "board_id": 0})
    board = client.clst_hal({"get_resource_type": 9, "board_id": 0})
    if cluster.get("error_code") != 0 or board.get("error_code") != 0:
        raise RuntimeError(f"resource query failed: cluster={cluster}, board={board}")
    tasks = cluster["ret_ctx"]["task_list"]
    nodes = board["ret_ctx"]["node_list"]
    cores = nodes[0]["core_list"] if nodes else []
    return {
        "node_count": len(nodes),
        "task_ids": sorted(int(task["task_id"]) for task in tasks),
        "used_cores": sum(state == 2 for row in cores for state in row),
    }


def wait_snapshot(client: Any, expected: dict[str, Any], timeout: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    observed = snapshot(client)
    while observed != expected:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"resource fence expected={expected}, observed={observed}")
        time.sleep(0.05)
        observed = snapshot(client)
    return observed


class HardwareBudget:
    def __init__(self, report: dict[str, Any], path: Path) -> None:
        self.report = report
        self.path = path
        self.writes = 0

    def consume(self, operation: str) -> None:
        if self.writes >= MAX_HARDWARE_WRITES:
            raise RuntimeError("H2 write budget exhausted")
        self.writes += 1
        self.report["hardware_window"]["writes"] = self.writes
        self.report["hardware_window"]["last_operation"] = operation
        atomic_json(self.path, self.report)


def member_output(client: Any, task_id: int, member_id: str, spk_id: int) -> list[list[int]]:
    _, body = rust_rpc(
        client,
        "tick_domain_output_spike",
        task_id=task_id,
        member_id=member_id,
        data_id=spk_id,
    )
    return canonical(json.loads(body.decode("utf-8")))


def run_serial(
    client: Any,
    budget: HardwareBudget,
    task_id: int,
    inputs: dict[str, list[list[int]]],
) -> dict[str, Any]:
    duration_ns = 0
    outputs = {MEMBER_A: [], MEMBER_B: []}
    spk_ids = []
    for epoch in range(len(inputs[MEMBER_A])):
        # Persist the H2 budget before the write, but exclude that safety-file
        # I/O from the throughput measurement.
        budget.consume("spk_submit")
        epoch_started = time.perf_counter_ns()
        ready = None
        for member_id in (MEMBER_A, MEMBER_B):
            ready, _ = rust_rpc(
                client,
                "tick_domain_input_spike",
                json.dumps(inputs[member_id][epoch]).encode("utf-8"),
                task_id=task_id,
                member_id=member_id,
                epoch=epoch,
            )
        if not ready or not ready.get("ready"):
            raise RuntimeError(f"serial epoch {epoch} did not close barrier: {ready}")
        spk_id = int(ready["spk_id"])
        spk_ids.append(spk_id)
        for member_id in (MEMBER_A, MEMBER_B):
            outputs[member_id].extend(member_output(client, task_id, member_id, spk_id))
        duration_ns += time.perf_counter_ns() - epoch_started
    return {
        "duration_ms": duration_ns / 1e6,
        "outputs": outputs,
        "spk_ids": spk_ids,
    }


def run_bulk(
    client: Any,
    budget: HardwareBudget,
    task_id: int,
    inputs: dict[str, list[list[int]]],
) -> dict[str, Any]:
    budget.consume("spk_submit")
    started = time.perf_counter_ns()
    ready, _ = rust_rpc(
        client,
        "tick_domain_input_spikes_bulk",
        json.dumps(inputs, separators=(",", ":")).encode("utf-8"),
        task_id=task_id,
        start_epoch=0,
    )
    if not ready.get("ready"):
        raise RuntimeError(f"bulk window did not become ready: {ready}")
    spk_id = int(ready["spk_id"])
    outputs = {
        member_id: member_output(client, task_id, member_id, spk_id)
        for member_id in (MEMBER_A, MEMBER_B)
    }
    return {
        "duration_ms": (time.perf_counter_ns() - started) / 1e6,
        "outputs": outputs,
        "spk_ids": [spk_id],
        "epoch_count": int(ready["epoch_count"]),
    }


def verify_pair(
    inputs: dict[str, list[list[int]]],
    serial: dict[str, Any],
    bulk: dict[str, Any],
) -> None:
    if inputs[MEMBER_A] == inputs[MEMBER_B]:
        raise AssertionError("member input streams must be different")
    if serial["outputs"] != bulk["outputs"]:
        raise AssertionError(
            f"bit-exact divergence: serial={serial['outputs']!r} bulk={bulk['outputs']!r}"
        )
    for member_id in (MEMBER_A, MEMBER_B):
        if not any(serial["outputs"][member_id]):
            raise AssertionError(f"{member_id} produced no observable output")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="TickDomain bulk >=2x hard HIL gate")
    parser.add_argument("--dpk", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--api-port", type=int, default=55089)
    parser.add_argument("--model-path", default="config/tickdomain-fanout-twin")
    parser.add_argument("--offset", nargs=3, type=int, default=[0, 0, 1])
    parser.add_argument("--windows", nargs="+", type=int, default=[4, 8, 16])
    parser.add_argument("--threshold", type=float, default=2.0)
    parser.add_argument("--expected-cores", type=int, default=194)
    parser.add_argument("--deploy-settle-s", type=float, default=15.0)
    parser.add_argument(
        "--reconcile-only",
        action="store_true",
        help=(
            "deploy and fence the exact bundle, then release it without sending SPK; "
            "used for bounded app-scoped recovery before a fresh hard-gate run"
        ),
    )
    args = parser.parse_args()
    if not args.windows or any(window <= 0 or window > 64 for window in args.windows):
        parser.error("windows must be within 1..=64")
    if args.windows != sorted(set(args.windows)):
        parser.error("windows must be unique and ascending")
    if args.threshold < 2.0:
        parser.error("the project gate may not be weakened below 2.0x")
    estimated = estimated_hardware_writes(args.windows, args.reconcile_only)
    if estimated > MAX_HARDWARE_WRITES:
        parser.error(f"estimated H2 writes {estimated} exceed {MAX_HARDWARE_WRITES}")
    args.estimated_writes = estimated
    return args


def estimated_hardware_writes(windows: Sequence[int], reconcile_only: bool) -> int:
    # Deploy + READY fence + two logical-member releases.  The second member
    # release destroys the physical owner.  A reconciliation run intentionally
    # sends no reset/SPK traffic.
    if reconcile_only:
        return 4
    return 4 + sum(window + 3 for window in windows)


def main() -> int:
    args = parse_args()
    report: dict[str, Any] = {
        "schema": "darwin.tickdomain-bulk-2x-hil.v1",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "stage": "starting",
        "threshold": args.threshold,
        "windows": args.windows,
        "dpk": str(args.dpk),
        "dpk_sha256": sha256(args.dpk),
        "model_path": args.model_path,
        "mode": "reconcile_only" if args.reconcile_only else "performance_gate",
        "hardware_window": {
            "max_write_operations": MAX_HARDWARE_WRITES,
            "estimated_write_operations": args.estimated_writes,
            "writes": 0,
            "requires_clean_start_and_finish": True,
        },
        "cleanup": [],
    }
    atomic_json(args.report, report)

    import sys_os_api

    client = sys_os_api.APIClient()
    client.set_master(target_ip="127.0.0.1", target_port=args.api_port, passwd="123")
    budget = HardwareBudget(report, args.report)
    app_id = None
    task_id = None
    exit_code = 1
    try:
        baseline = snapshot(client)
        if baseline != EXPECTED_ZERO:
            raise RuntimeError(f"preflight requires 1/0/0, observed {baseline}")
        report.update(stage="preflight_passed", baseline=baseline)
        atomic_json(args.report, report)

        app_id, app_info = client.install_app(dpkfile=str(args.dpk), board_id=0)
        app_id = int(app_id)
        report.update(stage="app_installed", app_id=app_id, app_info=app_info)
        atomic_json(args.report, report)

        global_ids = list(range(0, 1025)) + [4097]
        global_ids += list(range(8192, 9217)) + [12289]
        budget.consume("dpk_deploy")
        task_id = int(
            client.task_create(
                app_id=app_id,
                model_path=args.model_path,
                offset=args.offset,
                tick_len=1,
                global_neuron_id_map={value: value for value in global_ids},
            )
        )
        resident = wait_snapshot(
            client,
            {
                "node_count": 1,
                "task_ids": [task_id],
                "used_cores": args.expected_cores,
            },
            30.0,
        )
        deadline = time.monotonic() + max(args.deploy_settle_s, 0.0)
        while time.monotonic() < deadline:
            time.sleep(min(0.25, deadline - time.monotonic()))
            if snapshot(client) != resident:
                raise RuntimeError("resource state changed during deploy settle")
        budget.consume("dma_write")
        if client.task_set_tick_len(1, task_id=task_id, app_id=app_id) != 0:
            raise RuntimeError("task_set_tick_len READY fence failed")
        report.update(stage="deploy_fenced", task_id=task_id, resident=resident)
        atomic_json(args.report, report)

        if args.reconcile_only:
            report.update(
                stage="reconcile_deploy_fenced",
                performance_samples=0,
                note="exact bundle fenced; cleanup will release task and uninstall app",
            )
            atomic_json(args.report, report)
            exit_code = 0
        else:
            results = []
            serial_samples = []
            bulk_samples = []
            for window in args.windows:
                inputs = member_window(window)
                budget.consume("dma_write")
                rust_rpc(client, "tick_domain_reset", task_id=task_id)
                serial = run_serial(client, budget, task_id, inputs)

                budget.consume("dma_write")
                rust_rpc(client, "tick_domain_reset", task_id=task_id)
                bulk = run_bulk(client, budget, task_id, inputs)
                verify_pair(inputs, serial, bulk)

                serial_ms = float(serial["duration_ms"])
                bulk_ms = float(bulk["duration_ms"])
                speedup = serial_ms / bulk_ms
                serial_samples.append(serial_ms)
                bulk_samples.append(bulk_ms)
                results.append(
                    {
                        "window": window,
                        "serial_ms": serial_ms,
                        "bulk_ms": bulk_ms,
                        "speedup": speedup,
                        "serial_member_epochs_per_s": 2_000.0 * window / serial_ms,
                        "bulk_member_epochs_per_s": 2_000.0 * window / bulk_ms,
                        "input_digests": {
                            member_id: stream_digest(inputs[member_id])
                            for member_id in (MEMBER_A, MEMBER_B)
                        },
                        "output_digests": {
                            member_id: stream_digest(bulk["outputs"][member_id])
                            for member_id in (MEMBER_A, MEMBER_B)
                        },
                        "serial_spk_count": len(serial["spk_ids"]),
                        "bulk_spk_count": len(bulk["spk_ids"]),
                        "bit_exact": True,
                    }
                )
                report.update(stage=f"window_{window}_passed", results=results)
                atomic_json(args.report, report)

            aggregate_speedup = sum(serial_samples) / sum(bulk_samples)
            target_speedup = float(results[-1]["speedup"])
            passed = aggregate_speedup >= args.threshold and target_speedup >= args.threshold
            report.update(
                stage="performance_gate_passed" if passed else "performance_gate_failed",
                bit_exact=True,
                different_member_inputs=True,
                results=results,
                serial_latency=latency_summary(serial_samples),
                bulk_latency=latency_summary(bulk_samples),
                aggregate={
                    "serial_total_ms": sum(serial_samples),
                    "bulk_total_ms": sum(bulk_samples),
                    "speedup": aggregate_speedup,
                    "largest_window_speedup": target_speedup,
                    "threshold": args.threshold,
                    "passed": passed,
                },
            )
            atomic_json(args.report, report)
            if not passed:
                raise RuntimeError(
                    f"2x gate failed: aggregate={aggregate_speedup:.6f}x "
                    f"largest_window={target_speedup:.6f}x"
                )
            exit_code = 0
    except Exception as error:
        report.update(stage="failed", error=repr(error), traceback=traceback.format_exc())
        atomic_json(args.report, report)
    finally:
        if task_id is not None and app_id is not None:
            try:
                for member_id in (MEMBER_A, MEMBER_B):
                    budget.consume("app_scoped_cleanup")
                    outcome, _ = rust_rpc(
                        client,
                        "tick_domain_release_member",
                        task_id=task_id,
                        member_id=member_id,
                    )
                    report["cleanup"].append(
                        {
                            "operation": "tick_domain_release_member",
                            "task_id": task_id,
                            "member_id": member_id,
                            "outcome": outcome,
                        }
                    )
                wait_snapshot(client, EXPECTED_ZERO, 10.0)
            except Exception as error:
                report["cleanup"].append(
                    {"operation": "tick_domain_release_member", "error": repr(error)}
                )
                exit_code = 1
        if app_id is not None:
            try:
                result = client.uninstall_app(app_id=app_id)
                report["cleanup"].append(
                    {"operation": "uninstall_app", "app_id": app_id, "result": result}
                )
            except Exception as error:
                report["cleanup"].append({"operation": "uninstall_app", "error": repr(error)})
                exit_code = 1
        try:
            report["final_resource"] = wait_snapshot(client, EXPECTED_ZERO, 10.0)
        except Exception as error:
            report["cleanup"].append({"operation": "final_fence", "error": repr(error)})
            exit_code = 1
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        if exit_code == 0:
            report["stage"] = "passed_and_clean"
        atomic_json(args.report, report)
        close_client(client)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
