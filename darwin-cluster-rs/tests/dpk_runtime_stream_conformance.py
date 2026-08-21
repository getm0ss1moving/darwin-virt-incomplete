#!/usr/bin/env python3
"""Run a real RuntimeOS DPK through Rust Cluster and the Rust mock Node."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

from wuyuan.dpk.dpk import DPK


def reserve_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def wait_for_listener(port: int, process: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate()
            raise RuntimeError(
                f"process exited with {process.returncode}:\n{stdout}\n{stderr}"
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return
        except OSError:
            time.sleep(0.02)
    raise TimeoutError(f"process did not listen on port {port}")


def wait_for_file(path: Path, processes: list[subprocess.Popen[str]]) -> None:
    app_log = path.parent / "app.log"
    error_log = path.parent / "error.log"
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                stdout, stderr = process.communicate()
                raise RuntimeError(
                    f"process exited with {process.returncode}:\n{stdout}\n{stderr}"
                )
        if path.is_file():
            return
        if error_log.is_file():
            error = error_log.read_text(encoding="utf-8", errors="replace")
            if "Traceback (most recent call last)" in error:
                output = (
                    app_log.read_text(encoding="utf-8", errors="replace")
                    if app_log.is_file()
                    else ""
                )
                raise RuntimeError(f"DPK entry failed:\nstdout:\n{output}\nstderr:\n{error}")
        time.sleep(0.05)
    output = (
        app_log.read_text(encoding="utf-8", errors="replace")
        if app_log.is_file()
        else ""
    )
    error = (
        error_log.read_text(encoding="utf-8", errors="replace")
        if error_log.is_file()
        else ""
    )
    raise TimeoutError(
        f"application did not create {path}\nstdout:\n{output}\nstderr:\n{error}"
    )


def rewrite_benchmark(source: Path, destination: Path) -> None:
    with zipfile.ZipFile(source, "r") as input_archive, zipfile.ZipFile(
        destination, "w"
    ) as output_archive:
        for info in input_archive.infolist():
            data = input_archive.read(info)
            if info.filename == "META-INF/configure.json":
                configure = json.loads(data)
                configure["options"]["repeats"] = 1
                configure["options"]["inter_run_drain_ms"] = 0.0
                data = json.dumps(configure, indent=2).encode()
            output_archive.writestr(info, data)


def stop_process(process: subprocess.Popen[str]) -> tuple[str, str]:
    if process.poll() is None:
        process.terminate()
        try:
            return process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
    return process.communicate(timeout=5)


def spike_tick_counts(record_root: Path) -> tuple[list[int], list[int]]:
    command_types = []
    tick_counts = []
    for path in sorted(record_root.glob("*-request.bin")):
        wire = path.read_bytes()
        if len(wire) < 32:
            raise AssertionError(f"truncated Node record: {path}")
        request_id_count, command_type = struct.unpack_from("<II", wire, 8)
        command_types.append(command_type)
        if command_type == 0:
            body_offset = 24 + request_id_count * 8
            tick_counts.append(struct.unpack_from("<I", wire, body_offset + 8)[0])
    return command_types, tick_counts


def parse_endpoint(endpoint: str) -> tuple[str, int]:
    if not endpoint.startswith("tcp://") or ":" not in endpoint[6:]:
        raise ValueError(f"invalid TCP endpoint: {endpoint!r}")
    host, raw_port = endpoint[6:].rsplit(":", 1)
    return host, int(raw_port)


def summarize_trace(path: Path, expected_spikes: int) -> dict[str, object]:
    events = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        try:
            event = json.loads(line)
        except json.JSONDecodeError as error:
            raise AssertionError(f"invalid trace JSONL line {line_number}: {error}") from error
        if event.get("schema") != "darwin.trace.v1":
            raise AssertionError(f"unexpected trace schema on line {line_number}: {event!r}")
        events.append(event)

    inferences = [
        event
        for event in events
        if event.get("component") == "cluster" and event.get("stage") == "inference"
    ]
    if len(inferences) != expected_spikes:
        raise AssertionError(
            f"expected {expected_spikes} inference trace events, got {len(inferences)}"
        )
    app_input_spk_ids = {
        event.get("spk_id")
        for event in events
        if event.get("component") == "app_rpc"
        and event.get("rpc_api") == "task_input_spike"
    }
    app_output_spk_ids = {
        event.get("spk_id")
        for event in events
        if event.get("component") == "app_rpc"
        and event.get("rpc_api") == "task_output_spike"
    }
    node_request_ids = {
        event.get("request_id")
        for event in events
        if event.get("component") == "node" and event.get("stage") == "command_decode"
    }
    missing_joins = []
    for event in inferences:
        spk_id = event.get("spk_id")
        request_id = event.get("request_id")
        if (
            spk_id is None
            or request_id is None
            or spk_id not in app_input_spk_ids
            or spk_id not in app_output_spk_ids
            or request_id not in node_request_ids
        ):
            missing_joins.append({"spk_id": spk_id, "request_id": request_id})
    if missing_joins:
        raise AssertionError(f"trace chain has missing joins: {missing_joins[:5]!r}")

    stage_counts: dict[str, int] = {}
    for event in events:
        stage = f"{event.get('component')}:{event.get('stage')}"
        stage_counts[stage] = stage_counts.get(stage, 0) + 1
    error_events = [event for event in events if event.get("outcome") != "ok"]
    if error_events:
        raise AssertionError(f"successful conformance run emitted errors: {error_events[:3]!r}")
    return {
        "schema": "darwin.trace.v1",
        "events": len(events),
        "processes": len({event.get("pid") for event in events}),
        "request_ids": len(
            {event.get("request_id") for event in events if event.get("request_id")}
        ),
        "spk_ids": len({event.get("spk_id") for event in inferences}),
        "joined_inferences": len(inferences),
        "missing_joins": 0,
        "error_events": 0,
        "stage_counts": dict(sorted(stage_counts.items())),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cluster-binary", type=Path, required=True)
    parser.add_argument("--node-binary", type=Path)
    parser.add_argument("--node-endpoint")
    parser.add_argument("--reply-port", type=int)
    parser.add_argument("--manage-port", type=int)
    parser.add_argument("--reply-bind-host", default="127.0.0.1")
    parser.add_argument("--sync-ip")
    parser.add_argument("--fixed-offset", nargs=2, type=int, metavar=("X", "Y"))
    parser.add_argument("--preferred-task-id", type=int, default=1)
    parser.add_argument(
        "--input-edge",
        choices=("top", "right", "bottom", "left"),
        default="top",
    )
    parser.add_argument("--input-dma-port", type=int, default=2)
    parser.add_argument("--input-source-coordinate", type=int)
    parser.add_argument("--record-output-dir", type=Path)
    parser.add_argument("--trace-output", type=Path)
    parser.add_argument("--expect-hardware-output", action="store_true")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--dpk", type=Path, required=True)
    parser.add_argument("--recipe-config", type=Path, required=True)
    args = parser.parse_args()

    if (args.node_binary is None) == (args.node_endpoint is None):
        parser.error("specify exactly one of --node-binary or --node-endpoint")
    if args.expect_hardware_output and args.node_endpoint is None:
        parser.error("--expect-hardware-output requires --node-endpoint")
    if args.node_endpoint is not None and (
        args.reply_port is None or args.manage_port is None
    ):
        parser.error("remote Node mode requires --reply-port and --manage-port")

    cluster_binary = args.cluster_binary.resolve()
    node_binary = args.node_binary.resolve() if args.node_binary else None
    source_dpk = args.dpk.resolve()
    recipe_config = args.recipe_config.resolve()
    trace_output = args.trace_output.resolve() if args.trace_output else None
    if trace_output is not None:
        if trace_output.exists():
            parser.error(f"trace output already exists: {trace_output}")
        trace_output.parent.mkdir(parents=True, exist_ok=True)
    child_env = os.environ.copy()
    if trace_output is not None:
        child_env["DARWIN_TRACE_JSONL"] = str(trace_output)

    with tempfile.TemporaryDirectory(prefix="darwin-dpk-runtime-stream-") as temporary:
        root = Path(temporary)
        dpk = root / "stream.dpk"
        rewrite_benchmark(source_dpk, dpk)

        rpc_port, app_port = reserve_port(), reserve_port()
        mock_dma = node_binary is not None
        if mock_dma:
            node_port, reply_port, manage_port = [reserve_port() for _ in range(3)]
            node_endpoint = f"tcp://127.0.0.1:{node_port}"
            sync_ip = "127.0.0.1"
        else:
            node_endpoint = str(args.node_endpoint)
            sync_host, node_port = parse_endpoint(node_endpoint)
            reply_port = int(args.reply_port)
            manage_port = int(args.manage_port)
            sync_ip = args.sync_ip or sync_host
        recipes = root / "recipes.json"
        recipes.write_text(
            json.dumps(
                {
                    "format_version": 1,
                    "board_id": 0,
                    "board_node_id": 0,
                    "input_dma_port": args.input_dma_port,
                    "tick_len_ms": 1,
                    "placement_policy": "best_fit",
                    "sync_target": {
                        "ip": sync_ip,
                        "port": node_port,
                        "board_id": 0,
                        "node_id": 32768,
                    },
                    "models": [
                        {
                            "name": "dvs81-package-relative",
                            "model_path": "config/dvsgc_snn_t50_c81/dvsgc",
                            "config": str(recipe_config),
                            "preferred_task_id": args.preferred_task_id,
                            "fixed_offset": args.fixed_offset,
                            "input_edge": args.input_edge,
                            "input_source_coordinate": args.input_source_coordinate,
                            "input_dma_port": args.input_dma_port,
                            "tick_count": 55,
                            "drain_ticks": 5,
                            "control_input_id": None,
                            "verification_input_id": 0,
                            "default_spike_type": 0,
                        }
                    ],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        app_state = root / "apps"
        app_config = root / "app-config.json"
        app_config.write_text(
            json.dumps(
                {
                    "state_root": str(app_state),
                    "board_id": 0,
                    "api_ip": "127.0.0.1",
                    "api_port": rpc_port,
                    "public_ip": "127.0.0.1",
                    "port_start": app_port,
                    "port_end": app_port,
                    "python_executable": sys.executable,
                    "max_upload_bytes": 64 * 1024 * 1024,
                    "max_extracted_bytes": 128 * 1024 * 1024,
                    "startup_grace_ms": 25,
                    "shutdown_grace_ms": 1_000,
                },
                indent=2,
            ),
            encoding="utf-8",
        )

        records = root / "node-records"
        node = None
        if node_binary is not None:
            node = subprocess.Popen(
                [
                    str(node_binary),
                    "serve-mock",
                    node_endpoint,
                    f"tcp://127.0.0.1:{reply_port}",
                    f"tcp://127.0.0.1:{manage_port}",
                    str(records),
                ],
                cwd=root,
                env=child_env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        cluster = subprocess.Popen(
            [
                str(cluster_binary),
                "rpc-serve-recipes-apps",
                f"tcp://127.0.0.1:{rpc_port}",
                str(recipes),
                str(root / "cache"),
                str(app_config),
                node_endpoint,
                f"tcp://{args.reply_bind_host}:{reply_port}",
                f"tcp://{args.reply_bind_host}:{manage_port}",
            ],
            cwd=root,
            env=child_env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            wait_for_listener(rpc_port, cluster)
            client = DPK("123", "127.0.0.1", rpc_port)
            _, app_id = client.install(str(dpk), board_id=0)
            result_path = app_state / f"work_{app_id}" / "dpk" / "script" / "stream_result.json"
            monitored_processes = [cluster] + ([node] if node is not None else [])
            wait_for_file(result_path, monitored_processes)
            result = json.loads(result_path.read_text(encoding="utf-8"))
            samples = result["samples"]
            if len(samples) != 3:
                raise AssertionError(f"expected three stream samples, got {len(samples)}")
            chunked = [sample for sample in samples if sample["mode"] == "stateful_chunked"]
            if [sample["chunk_size"] for sample in chunked] != [1, 10]:
                raise AssertionError(f"unexpected chunked samples: {chunked!r}")
            if not all(sample["bit_exact"] for sample in chunked):
                raise AssertionError("chunked outputs differ from one-shot output")
            if args.expect_hardware_output and result.get("failed") is not False:
                raise AssertionError(f"hardware benchmark reported failure: {result!r}")

            client.darwin_os._assign_app(app_id)
            client.uninstall(app_id)
            time.sleep(0.2)
            command_types: list[int] = []
            tick_counts: list[int] = []
            if mock_dma:
                command_types, tick_counts = spike_tick_counts(records)
                expected_ticks = [55] + [1] * 49 + [6] + [10] * 4 + [15]
                if tick_counts != expected_ticks:
                    raise AssertionError(
                        f"dynamic SPK tick sequence differs:\n{tick_counts}\n!=\n{expected_ticks}"
                    )
                if command_types.count(9) != 1:
                    raise AssertionError("single-board run must initialize the Node exactly once")
                if command_types.count(4) != 3:
                    raise AssertionError("each benchmark stream must have one task reset")
                if command_types.count(0) != len(expected_ticks):
                    raise AssertionError("unexpected Type-0 request count")
            catalog = json.loads((app_state / "apps.json").read_text(encoding="utf-8"))
            if catalog["apps"][0]["phase"] != "uninstalled":
                raise AssertionError(f"app was not uninstalled: {catalog!r}")
            trace_summary = (
                summarize_trace(trace_output, len(tick_counts))
                if trace_output is not None and mock_dma
                else None
            )

            report = {
                "status": "pass",
                "app_id": app_id,
                "samples": len(samples),
                "spike_requests": len(tick_counts) if mock_dma else None,
                "spike_tick_prefix": tick_counts[:8] if mock_dma else None,
                "spike_tick_suffix": tick_counts[-8:] if mock_dma else None,
                "node_reset_count": command_types.count(9) if mock_dma else None,
                "task_reset_count": command_types.count(4) if mock_dma else None,
                "task_destroy_count": command_types.count(7) if mock_dma else None,
                "mock_dma": mock_dma,
                "hardware_output_valid": result.get("failed") is False,
                "trace_summary": trace_summary,
                "benchmark_result": result,
            }
            rendered = json.dumps(report, indent=2) + "\n"
            if args.output:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(rendered, encoding="utf-8")
            if args.record_output_dir:
                if not mock_dma:
                    raise AssertionError("--record-output-dir requires a local mock Node")
                shutil.copytree(records, args.record_output_dir)
            print(rendered, end="")
        finally:
            failed = sys.exc_info()[0] is not None
            cluster_out, cluster_err = stop_process(cluster)
            stopped = [("cluster", cluster, cluster_out, cluster_err)]
            if node is not None:
                node_out, node_err = stop_process(node)
                stopped.append(("node", node, node_out, node_err))
            for name, process, stdout, stderr in stopped:
                if failed or process.returncode not in (0, -signal.SIGTERM):
                    print(f"{name} stdout:\n{stdout}", file=sys.stderr)
                    print(f"{name} stderr:\n{stderr}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
