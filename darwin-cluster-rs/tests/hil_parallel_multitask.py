#!/usr/bin/env python3
"""Compare serial and batched execution for two resident Darwin tasks."""

from __future__ import annotations

import argparse
import json
import os
import statistics
import tempfile
import time
from pathlib import Path

import sys_os_api
from wuyuan.runtime.runtime_os import RuntimeOS


def close_api_client(client) -> None:
    try:
        client.poller.unregister(client._zmq_socket)
    except (AttributeError, KeyError):
        pass
    try:
        client._zmq_socket.close(linger=0)
        client._context.term()
    except AttributeError:
        pass


def resource_snapshot(client) -> dict[str, object]:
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


def runtime(model_path: Path) -> RuntimeOS:
    return RuntimeOS(
        snn_impl_path=str(model_path),
        preserved_neuron_pop_ids=[],
        dt=1,
        batch_size=1,
        offset=(-1, -1, -1),
        tick_len=1,
        tick_len_unit="ms",
    )


def condensed_id(runtime_os: RuntimeOS, original_id: int) -> int:
    mapping = runtime_os.get_condensed_global_neuron_map()
    if isinstance(mapping, dict):
        for key in (original_id, str(original_id)):
            if key in mapping:
                return int(mapping[key])
    raise AssertionError(f"global neuron ID {original_id} is absent from {mapping!r}")


def make_ticks(runtime_os: RuntimeOS, data_ticks: int) -> list[list[int]]:
    data = condensed_id(runtime_os, 0)
    control = condensed_id(runtime_os, 1024)
    return [[data, control] for _ in range(data_ticks)]


def reset_pair(runtimes: tuple[RuntimeOS, RuntimeOS]) -> None:
    for runtime_os in runtimes:
        runtime_os.reset()


def run_serial(
    clients: tuple[sys_os_api.APIClient, sys_os_api.APIClient],
    task_ids: tuple[int, int],
    ticks: tuple[list[list[int]], list[list[int]]],
) -> tuple[float, tuple[list[list[int]], list[list[int]]]]:
    started = time.perf_counter_ns()
    first_id = clients[0].task_input_spike(ticks[0], task_id=task_ids[0], time=len(ticks[0]))
    first = clients[0].task_output_spike(task_id=task_ids[0], data_id=first_id)
    second_id = clients[1].task_input_spike(ticks[1], task_id=task_ids[1], time=len(ticks[1]))
    second = clients[1].task_output_spike(task_id=task_ids[1], data_id=second_id)
    return (time.perf_counter_ns() - started) / 1e6, (first, second)


def run_parallel(
    clients: tuple[sys_os_api.APIClient, sys_os_api.APIClient],
    task_ids: tuple[int, int],
    ticks: tuple[list[list[int]], list[list[int]]],
) -> tuple[float, tuple[list[list[int]], list[list[int]]]]:
    started = time.perf_counter_ns()
    first_id = clients[0].task_input_spike(ticks[0], task_id=task_ids[0], time=len(ticks[0]))
    second_id = clients[1].task_input_spike(ticks[1], task_id=task_ids[1], time=len(ticks[1]))
    first = clients[0].task_output_spike(task_id=task_ids[0], data_id=first_id)
    second = clients[1].task_output_spike(task_id=task_ids[1], data_id=second_id)
    return (time.perf_counter_ns() - started) / 1e6, (first, second)


def output_summary(output: list[list[int]]) -> dict[str, int]:
    return {
        "ticks": len(output),
        "spikes": sum(len(tick) for tick in output),
        "nonempty_ticks": sum(bool(tick) for tick in output),
    }


def aggregate(values: list[float]) -> dict[str, float]:
    return {
        "mean_ms": statistics.fmean(values),
        "median_ms": statistics.median(values),
        "min_ms": min(values),
        "max_ms": max(values),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-port", type=int, default=55089)
    parser.add_argument("--password", default="123")
    parser.add_argument("--top-model", type=Path, required=True)
    parser.add_argument("--bottom-model", type=Path, required=True)
    parser.add_argument("--data-ticks", type=int, default=8)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=8)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.data_ticks <= 0 or args.warmups < 0 or args.repeats <= 0:
        parser.error("data-ticks/repeats must be positive and warmups non-negative")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    previous_cwd = Path.cwd()
    resources = sys_os_api.APIClient()
    resources.set_master(target_ip="127.0.0.1", target_port=args.api_port, passwd=args.password)
    assert resource_snapshot(resources) == {"task_ids": [], "used_cores": 0}

    runtimes: list[RuntimeOS] = []
    clients: tuple[sys_os_api.APIClient, sys_os_api.APIClient] | None = None
    report: dict[str, object] = {}
    try:
        with tempfile.TemporaryDirectory(prefix="darwin-parallel-hil-") as temporary:
            os.chdir(temporary)
            Path("config_os.json").write_text(
                json.dumps(
                    {
                        "task_server_ip": "127.0.0.1",
                        "task_server_port": args.api_port,
                        "app_server_ip": "127.0.0.1",
                        "app_server_port": args.api_port,
                        "app_id": 7,
                        "target_id": 7,
                        "self_id": 7,
                    }
                ),
                encoding="utf-8",
            )
            runtimes.append(runtime(args.top_model.resolve()))
            runtimes.append(runtime(args.bottom_model.resolve()))
            os_a, task_list_a = runtimes[0].get_os()
            os_b, task_list_b = runtimes[1].get_os()
            assert len(task_list_a) == 1 and len(task_list_b) == 1
            clients = (os_a, os_b)
            task_ids = (int(task_list_a[0]), int(task_list_b[0]))
            assert task_ids == (1, 2), task_ids
            resident = resource_snapshot(resources)
            assert resident == {"task_ids": [1, 2], "used_cores": 194}, resident

            input_ticks = (
                make_ticks(runtimes[0], args.data_ticks),
                make_ticks(runtimes[1], args.data_ticks),
            )
            baseline_outputs = None
            for _ in range(args.warmups):
                reset_pair((runtimes[0], runtimes[1]))
                _, baseline_outputs = run_serial(clients, task_ids, input_ticks)
                reset_pair((runtimes[0], runtimes[1]))
                _, parallel_outputs = run_parallel(clients, task_ids, input_ticks)
                assert parallel_outputs == baseline_outputs

            serial_ms: list[float] = []
            parallel_ms: list[float] = []
            for _ in range(args.repeats):
                reset_pair((runtimes[0], runtimes[1]))
                duration, outputs = run_serial(clients, task_ids, input_ticks)
                if baseline_outputs is None:
                    baseline_outputs = outputs
                assert outputs == baseline_outputs
                serial_ms.append(duration)

                reset_pair((runtimes[0], runtimes[1]))
                duration, outputs = run_parallel(clients, task_ids, input_ticks)
                assert outputs == baseline_outputs
                parallel_ms.append(duration)

            assert baseline_outputs is not None
            serial = aggregate(serial_ms)
            parallel = aggregate(parallel_ms)
            report = {
                "schema": "darwin.parallel_multitask_hil.v1",
                "models": [str(args.top_model.resolve()), str(args.bottom_model.resolve())],
                "task_ids": list(task_ids),
                "resident": resident,
                "data_ticks": args.data_ticks,
                "hardware_ticks": args.data_ticks + 2,
                "events_per_task": sum(map(len, input_ticks[0])),
                "warmups": args.warmups,
                "repeats": args.repeats,
                "serial_samples_ms": serial_ms,
                "parallel_samples_ms": parallel_ms,
                "serial": serial,
                "parallel": parallel,
                "speedup_mean": serial["mean_ms"] / parallel["mean_ms"],
                "pair_throughput_serial_per_s": 2000.0 / serial["mean_ms"],
                "pair_throughput_parallel_per_s": 2000.0 / parallel["mean_ms"],
                "outputs": [output_summary(output) for output in baseline_outputs],
                "serial_batched_outputs_bit_exact": True,
                "cross_task_outputs_bit_exact": baseline_outputs[0] == baseline_outputs[1],
            }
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
        final_resources = resource_snapshot(resources)
        report["final_resources"] = final_resources
        close_api_client(resources)
        args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    assert report["final_resources"] == {"task_ids": [], "used_cores": 0}, report
    assert not report.get("cleanup_errors"), report
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
