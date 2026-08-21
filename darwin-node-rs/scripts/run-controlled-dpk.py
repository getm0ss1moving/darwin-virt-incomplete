#!/usr/bin/env python3
import argparse
import json
import os
import re
import subprocess
import time
from pathlib import Path

import sys_os_api
from wuyuan.dpk.dpk import DPK


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dpk", type=Path, required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=48089)
    parser.add_argument("--password", default=os.environ.get("DARWIN_PASSWORD"))
    parser.add_argument("--board-id", type=int, default=0)
    parser.add_argument("--container", default="new_darwinos_env")
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--done-marker", default="BENCH_DONE")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not args.password:
        parser.error("--password or DARWIN_PASSWORD is required")
    return args


def docker(container, *command):
    result = subprocess.run(
        ["docker", "exec", container, *command],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return result.stdout


def resource_client(args):
    client = sys_os_api.APIClient()
    client.set_master(
        target_ip=args.host,
        target_port=args.port,
        passwd=args.password,
    )
    return client


def query_tasks(client, board_id):
    response = client.clst_hal({"get_resource_type": 9, "board_id": board_id})
    if response.get("error_code") != 0:
        raise RuntimeError(f"clst_hal failed: {response}")
    return response["ret_ctx"].get("task_list", [])


def locate_work_dir(container, dpk_id, timeout):
    deadline = time.monotonic() + timeout
    pattern = re.compile(r"/recved_file/(work_\d+)/dpk")
    while time.monotonic() < deadline:
        line = docker(
            container,
            "sh",
            "-lc",
            f"grep -hF 'install dpk [{dpk_id}] to path:' "
            "/app/darwinos_cluster/app_*.log | tail -n 1",
        )
        match = pattern.search(line)
        if match:
            return match.group(1)
        time.sleep(0.2)
    raise TimeoutError(f"cannot locate work directory for DPK {dpk_id}")


def wait_for_result(container, work_dir, timeout, done_marker):
    root = f"/app/darwinos_cluster/os_cache/recved_file/{work_dir}/dpk/script"
    deadline = time.monotonic() + timeout
    app_log = ""
    error_log = ""
    while time.monotonic() < deadline:
        app_log = docker(container, "cat", f"{root}/app.log")
        error_log = docker(container, "cat", f"{root}/error.log")
        if done_marker in app_log:
            return "done", app_log, error_log
        if "BENCH_ERROR" in app_log or "Traceback" in error_log:
            return "error", app_log, error_log
        time.sleep(0.2)
    return "timeout", app_log, error_log


def wait_empty(client, board_id, timeout):
    deadline = time.monotonic() + timeout
    tasks = query_tasks(client, board_id)
    while tasks and time.monotonic() < deadline:
        time.sleep(0.2)
        tasks = query_tasks(client, board_id)
    return tasks


def benchmark_events(app_log):
    events = []
    for line in app_log.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and str(value.get("event", "")).startswith(
            "BENCH_"
        ):
            events.append(value)
    return events


def main():
    args = parse_args()
    dpk_path = args.dpk.resolve()
    if not dpk_path.is_file():
        raise FileNotFoundError(dpk_path)

    client = resource_client(args)
    tasks_before = query_tasks(client, args.board_id)
    if tasks_before:
        raise RuntimeError(f"controlled run requires an empty chip: {tasks_before}")

    manager = DPK(args.password, args.host, args.port)
    dpk_id = None
    result = {"dpk": str(dpk_path), "tasks_before": tasks_before}
    try:
        install_result = manager.install(str(dpk_path), board_id=args.board_id)
        dpk_id = int(install_result[1])
        result["dpk_id"] = dpk_id
        result["install_result"] = repr(install_result)
        work_dir = locate_work_dir(args.container, dpk_id, args.timeout)
        result["work_dir"] = work_dir
        status, app_log, error_log = wait_for_result(
            args.container, work_dir, args.timeout, args.done_marker
        )
        result["status"] = status
        result["tasks_during"] = query_tasks(client, args.board_id)
        result["app_log_tail"] = app_log.splitlines()[-5:]
        result["error_log_tail"] = error_log.splitlines()[-5:]
        events = benchmark_events(app_log)
        samples = [event for event in events if event.get("event") == "BENCH_SAMPLE"]
        done = next(
            (event for event in reversed(events) if event.get("event") == "BENCH_DONE"),
            None,
        )
        result["benchmark_sample_count"] = len(samples)
        result["benchmark_done"] = done
        result["benchmark_samples_valid"] = bool(samples) and all(
            event.get("output_valid") is True for event in samples
        )
    finally:
        if dpk_id is not None:
            manager.uninstall(dpk_id)
        result["tasks_after"] = wait_empty(client, args.board_id, args.timeout)

    rendered = json.dumps(result, indent=2, ensure_ascii=False) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered, encoding="utf-8")
    print(rendered, end="", flush=True)

    benchmark_valid = True
    if args.done_marker == "BENCH_DONE":
        benchmark_valid = (
            result.get("benchmark_done", {}).get("outputs_valid") is True
            and result.get("benchmark_samples_valid") is True
        )
    if (
        result.get("status") != "done"
        or result["tasks_after"]
        or not benchmark_valid
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
