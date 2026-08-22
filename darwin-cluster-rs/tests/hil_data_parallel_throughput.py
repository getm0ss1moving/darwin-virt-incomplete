#!/usr/bin/env python3
"""Measure end-to-end throughput for two replicas of one Darwin network.

This runner deliberately uses different inputs for replica A and B.  It compares
strict serial execution with two application threads submitting independent
RuntimeOS requests at the same time.  The safe Node path may still serialize SPK
hardware rounds; the measured speedup is therefore an observation, not an
assumption of physical tick parallelism.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Sequence


TickStream = list[list[int]]


def percentile(values: Sequence[float], quantile: float) -> float:
    """Return a linearly interpolated percentile for a non-empty sample."""

    if not values:
        raise ValueError("percentile requires at least one value")
    if not 0.0 <= quantile <= 1.0:
        raise ValueError("quantile must be in [0, 1]")
    ordered = sorted(float(value) for value in values)
    position = (len(ordered) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def latency_summary(values: Sequence[float]) -> dict[str, float]:
    if not values:
        raise ValueError("latency summary requires at least one value")
    sample = [float(value) for value in values]
    return {
        "mean_ms": statistics.fmean(sample),
        "p50_ms": percentile(sample, 0.50),
        "p95_ms": percentile(sample, 0.95),
        "p99_ms": percentile(sample, 0.99),
        "min_ms": min(sample),
        "max_ms": max(sample),
    }


def canonical_output(output: Any) -> list[list[int]]:
    return [[int(value) for value in tick] for tick in output]


def ticks_digest(ticks: TickStream) -> str:
    body = json.dumps(ticks, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    return hashlib.sha256(body).hexdigest()


def build_builtin_ticks(
    pattern: str,
    data_ticks: int,
    data_id: int,
    control_id: int,
) -> TickStream:
    """Build deterministic fixtures for a small fanout-style controlled model."""

    if data_ticks <= 0:
        raise ValueError("data_ticks must be positive")
    if pattern == "dense":
        return [[data_id, control_id] for _ in range(data_ticks)]
    if pattern == "alternating":
        return [
            [data_id, control_id] if tick % 2 == 0 else []
            for tick in range(data_ticks)
        ]
    if pattern == "pulse":
        return [[data_id, control_id]] + [[] for _ in range(data_ticks - 1)]
    raise ValueError(f"unknown input pattern: {pattern}")


def execute_one(
    client: Any,
    task_id: int,
    ticks: TickStream,
    start_barrier: threading.Barrier | None = None,
) -> dict[str, Any]:
    """Run one complete input-to-output request and retain latency phases."""

    if start_barrier is not None:
        start_barrier.wait(timeout=10.0)
    started_ns = time.perf_counter_ns()
    data_id = client.task_input_spike(ticks, task_id=task_id, time=len(ticks))
    submitted_ns = time.perf_counter_ns()
    output = client.task_output_spike(task_id=task_id, data_id=data_id)
    finished_ns = time.perf_counter_ns()
    return {
        "submit_ms": (submitted_ns - started_ns) / 1e6,
        "output_wait_ms": (finished_ns - submitted_ns) / 1e6,
        "e2e_ms": (finished_ns - started_ns) / 1e6,
        "output": canonical_output(output),
    }


def run_serial_pair(
    clients: tuple[Any, Any],
    task_ids: tuple[int, int],
    ticks: tuple[TickStream, TickStream],
) -> dict[str, Any]:
    started_ns = time.perf_counter_ns()
    tasks = (
        execute_one(clients[0], task_ids[0], ticks[0]),
        execute_one(clients[1], task_ids[1], ticks[1]),
    )
    return {
        "pair_ms": (time.perf_counter_ns() - started_ns) / 1e6,
        "tasks": tasks,
    }


def run_dp_pair(
    clients: tuple[Any, Any],
    task_ids: tuple[int, int],
    ticks: tuple[TickStream, TickStream],
) -> dict[str, Any]:
    """Submit both replicas concurrently from independent application clients."""

    barrier = threading.Barrier(3)
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="darwin-dp") as pool:
        futures = (
            pool.submit(execute_one, clients[0], task_ids[0], ticks[0], barrier),
            pool.submit(execute_one, clients[1], task_ids[1], ticks[1], barrier),
        )
        started_ns = time.perf_counter_ns()
        barrier.wait(timeout=10.0)
        tasks = (futures[0].result(), futures[1].result())
    return {
        "pair_ms": (time.perf_counter_ns() - started_ns) / 1e6,
        "tasks": tasks,
    }


def output_summary(output: list[list[int]]) -> dict[str, int]:
    return {
        "ticks": len(output),
        "spikes": sum(len(tick) for tick in output),
        "nonempty_ticks": sum(bool(tick) for tick in output),
    }


def summarize_runs(runs: Sequence[dict[str, Any]]) -> dict[str, Any]:
    pair_ms = [float(run["pair_ms"]) for run in runs]
    per_task: dict[str, Any] = {}
    for index, name in enumerate(("replica_a", "replica_b")):
        per_task[name] = {
            field: latency_summary(
                [float(run["tasks"][index][field]) for run in runs]
            )
            for field in ("submit_ms", "output_wait_ms", "e2e_ms")
        }
    return {
        "pair": latency_summary(pair_ms),
        "pair_samples_ms": pair_ms,
        "per_task": per_task,
        "aggregate_samples_per_s": 2000.0 / statistics.fmean(pair_ms),
    }


def close_api_client(client: Any) -> None:
    try:
        client.poller.unregister(client._zmq_socket)
    except (AttributeError, KeyError):
        pass
    try:
        client._zmq_socket.close(linger=0)
        client._context.term()
    except AttributeError:
        pass


def resource_snapshot(client: Any) -> dict[str, object]:
    cluster = client.clst_hal({"get_resource_type": 8, "board_id": 0})
    board = client.clst_hal({"get_resource_type": 9, "board_id": 0})
    assert cluster["error_code"] == 0, cluster
    assert board["error_code"] == 0, board
    tasks = cluster["ret_ctx"]["task_list"]
    core_matrix = board["ret_ctx"]["node_list"][0]["core_list"]
    return {
        "task_ids": sorted(int(task["task_id"]) for task in tasks),
        "used_cores": sum(state == 2 for row in core_matrix for state in row),
    }


def condensed_id(runtime_os: Any, original_id: int) -> int:
    mapping = runtime_os.get_condensed_global_neuron_map()
    if isinstance(mapping, dict):
        for key in (original_id, str(original_id)):
            if key in mapping:
                return int(mapping[key])
    raise AssertionError(f"global neuron ID {original_id} is absent from {mapping!r}")


def load_ticks(
    runtime_os: Any,
    fixture_path: Path | None,
    pattern: str,
    data_ticks: int,
    original_data_id: int,
    original_control_id: int,
) -> TickStream:
    if fixture_path is None:
        return build_builtin_ticks(
            pattern,
            data_ticks,
            condensed_id(runtime_os, original_data_id),
            condensed_id(runtime_os, original_control_id),
        )
    raw = json.loads(fixture_path.read_text(encoding="utf-8"))
    if not isinstance(raw, list) or not raw or not all(isinstance(tick, list) for tick in raw):
        raise ValueError(f"{fixture_path} must contain a non-empty JSON list of tick lists")
    return [
        [condensed_id(runtime_os, int(original_id)) for original_id in tick]
        for tick in raw
    ]


def reset_pair(runtimes: tuple[Any, Any]) -> None:
    for runtime_os in runtimes:
        runtime_os.reset()


def verify_outputs(
    run: dict[str, Any],
    golden: tuple[list[list[int]], list[list[int]]],
) -> None:
    actual = tuple(task["output"] for task in run["tasks"])
    assert actual == golden, {"actual": actual, "golden": golden}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Two-replica, different-input Darwin data-parallel throughput gate"
    )
    parser.add_argument("--api-host", default="127.0.0.1")
    parser.add_argument("--api-port", type=int, default=55089)
    parser.add_argument("--window-id", default="data-parallel-h2")
    parser.add_argument("--password", default=os.environ.get("DARWIN_PASSWORD", "123"))
    models = parser.add_mutually_exclusive_group(required=True)
    models.add_argument(
        "--model",
        type=Path,
        help="one dynamically placeable model path instantiated twice",
    )
    models.add_argument(
        "--model-pair",
        type=Path,
        nargs=2,
        metavar=("REPLICA_A", "REPLICA_B"),
        help="two materialized placement variants of the same logical network",
    )
    parser.add_argument(
        "--logical-model-id",
        help="required assertion label when --model-pair uses two placement variants",
    )
    parser.add_argument("--input-a-json", type=Path)
    parser.add_argument("--input-b-json", type=Path)
    parser.add_argument("--input-a-pattern", choices=("dense", "alternating", "pulse"), default="dense")
    parser.add_argument("--input-b-pattern", choices=("dense", "alternating", "pulse"), default="alternating")
    parser.add_argument("--data-ticks", type=int, default=8)
    parser.add_argument("--data-neuron-id", type=int, default=0)
    parser.add_argument("--control-neuron-id", type=int, default=1024)
    parser.add_argument("--expected-cores", type=int, default=194)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=20)
    parser.add_argument("--allow-output-collision", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.data_ticks <= 0 or args.warmups < 0 or args.repeats <= 0:
        parser.error("data-ticks/repeats must be positive and warmups non-negative")
    if args.model_pair is not None and not args.logical_model_id:
        parser.error("--model-pair requires --logical-model-id to assert one logical network")
    estimated_writes = 8 + 8 * (args.warmups + args.repeats)
    if estimated_writes > 64:
        parser.error(
            f"estimated H2 writes {estimated_writes} exceed one-window budget 64; "
            "reduce warmups/repeats and aggregate clean windows offline"
        )
    args.estimated_writes = estimated_writes
    return args


def main() -> int:
    args = parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    report: dict[str, Any] = {
        "schema": "darwin.data_parallel_throughput_hil.v1",
        "status": "running",
        "hardware_window": {
            "window_id": args.window_id,
            "max_write_operations": 64,
            "estimated_write_operations": args.estimated_writes,
            "requires_clean_start_and_finish": True,
        },
    }
    previous_cwd = Path.cwd()
    resources = None
    runtimes: list[Any] = []
    clients: tuple[Any, Any] | None = None
    failure: BaseException | None = None

    try:
        import sys_os_api
        from wuyuan.runtime.runtime_os import RuntimeOS

        model_paths = (
            (args.model.resolve(), args.model.resolve())
            if args.model is not None
            else (args.model_pair[0].resolve(), args.model_pair[1].resolve())
        )

        def make_runtime(model_path: Path) -> Any:
            return RuntimeOS(
                snn_impl_path=str(model_path),
                preserved_neuron_pop_ids=[],
                dt=1,
                batch_size=1,
                offset=(-1, -1, -1),
                tick_len=1,
                tick_len_unit="ms",
            )

        resources = sys_os_api.APIClient()
        resources.set_master(
            target_ip=args.api_host,
            target_port=args.api_port,
            passwd=args.password,
        )
        preflight = resource_snapshot(resources)
        assert preflight == {"task_ids": [], "used_cores": 0}, preflight
        report["preflight"] = preflight

        with tempfile.TemporaryDirectory(prefix="darwin-dp-throughput-") as temporary:
            os.chdir(temporary)
            Path("config_os.json").write_text(
                json.dumps(
                    {
                        "task_server_ip": args.api_host,
                        "task_server_port": args.api_port,
                        "app_server_ip": args.api_host,
                        "app_server_port": args.api_port,
                        "app_id": 7,
                        "target_id": 7,
                        "self_id": 7,
                    }
                ),
                encoding="utf-8",
            )
            setup_started_ns = time.perf_counter_ns()
            runtimes.extend(make_runtime(path) for path in model_paths)
            os_a, task_list_a = runtimes[0].get_os()
            os_b, task_list_b = runtimes[1].get_os()
            assert len(task_list_a) == 1 and len(task_list_b) == 1
            clients = (os_a, os_b)
            task_ids = (int(task_list_a[0]), int(task_list_b[0]))
            assert task_ids[0] != task_ids[1], task_ids

            resident = resource_snapshot(resources)
            assert resident["task_ids"] == sorted(task_ids), resident
            if args.expected_cores >= 0:
                assert resident["used_cores"] == args.expected_cores, resident
            resident_setup_ms = (time.perf_counter_ns() - setup_started_ns) / 1e6
            report.update(
                {
                    "models": [str(path) for path in model_paths],
                    "same_model_path": model_paths[0] == model_paths[1],
                    "logical_model_id": args.logical_model_id,
                    "task_ids": list(task_ids),
                    "resident": resident,
                    "resident_setup_ms": resident_setup_ms,
                }
            )

            input_ticks = (
                load_ticks(
                    runtimes[0], args.input_a_json, args.input_a_pattern, args.data_ticks,
                    args.data_neuron_id, args.control_neuron_id,
                ),
                load_ticks(
                    runtimes[1], args.input_b_json, args.input_b_pattern, args.data_ticks,
                    args.data_neuron_id, args.control_neuron_id,
                ),
            )
            assert len(input_ticks[0]) == len(input_ticks[1]), (
                "DP input fixtures must have the same tick length",
                tuple(map(len, input_ticks)),
            )
            input_digests = tuple(ticks_digest(ticks) for ticks in input_ticks)
            assert input_digests[0] != input_digests[1], "DP replicas must receive different inputs"
            report["input"] = {
                "different": True,
                "sha256": list(input_digests),
                "ticks": [len(ticks) for ticks in input_ticks],
                "events": [sum(map(len, ticks)) for ticks in input_ticks],
                "patterns": [
                    args.input_a_pattern if args.input_a_json is None else "json_fixture",
                    args.input_b_pattern if args.input_b_json is None else "json_fixture",
                ],
                "fixtures": [
                    str(args.input_a_json.resolve()) if args.input_a_json else None,
                    str(args.input_b_json.resolve()) if args.input_b_json else None,
                ],
            }

            reset_pair((runtimes[0], runtimes[1]))
            golden_run = run_serial_pair(clients, task_ids, input_ticks)
            golden = tuple(task["output"] for task in golden_run["tasks"])
            report["outputs"] = [output_summary(output) for output in golden]
            report["cross_replica_outputs_distinct"] = golden[0] != golden[1]
            if not args.allow_output_collision:
                assert golden[0] != golden[1], (
                    "different inputs produced identical outputs; provide stronger fixtures or pass "
                    "--allow-output-collision for an intentionally input-invariant network"
                )

            for _ in range(args.warmups):
                reset_pair((runtimes[0], runtimes[1]))
                verify_outputs(run_serial_pair(clients, task_ids, input_ticks), golden)
                reset_pair((runtimes[0], runtimes[1]))
                verify_outputs(run_dp_pair(clients, task_ids, input_ticks), golden)

            serial_runs: list[dict[str, Any]] = []
            dp_runs: list[dict[str, Any]] = []
            for _ in range(args.repeats):
                reset_pair((runtimes[0], runtimes[1]))
                serial_run = run_serial_pair(clients, task_ids, input_ticks)
                verify_outputs(serial_run, golden)
                serial_runs.append(serial_run)

                reset_pair((runtimes[0], runtimes[1]))
                dp_run = run_dp_pair(clients, task_ids, input_ticks)
                verify_outputs(dp_run, golden)
                dp_runs.append(dp_run)

            serial = summarize_runs(serial_runs)
            data_parallel = summarize_runs(dp_runs)
            report.update(
                {
                    "status": "passed",
                    "warmups": args.warmups,
                    "repeats": args.repeats,
                    "serial": serial,
                    "data_parallel": data_parallel,
                    "speedup_mean": (
                        serial["pair"]["mean_ms"] / data_parallel["pair"]["mean_ms"]
                    ),
                    "per_replica_outputs_bit_exact": True,
                    "execution_semantics": (
                        "two concurrent application clients; safe Node may serialize physical SPK "
                        "rounds to preserve the global tick marker"
                    ),
                    "measurement_scope": (
                        "steady-state RuntimeOS input through decoded output; reset and deployment "
                        "are excluded from pair latency, resident_setup_ms reports initial setup"
                    ),
                }
            )
    except BaseException as error:
        failure = error
        report.update({"status": "failed", "error": repr(error)})
    finally:
        os.chdir(previous_cwd)
        for runtime_os in reversed(runtimes):
            try:
                runtime_os.release()
            except Exception as error:
                report.setdefault("cleanup_errors", []).append(repr(error))
        if clients is not None:
            for client in clients:
                close_api_client(client)
        if resources is not None:
            try:
                report["final_resources"] = resource_snapshot(resources)
            finally:
                close_api_client(resources)
        cleanup_ok = (
            report.get("final_resources") == {"task_ids": [], "used_cores": 0}
            and not report.get("cleanup_errors")
        )
        if failure is None and not cleanup_ok:
            failure = AssertionError(f"cleanup gate failed: {report!r}")
            report.update({"status": "failed", "error": repr(failure)})
        args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    if failure is not None:
        raise failure
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
