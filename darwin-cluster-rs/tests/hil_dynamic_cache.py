#!/usr/bin/env python3
import argparse
import json
import pathlib
import time

import sys_os_api
from wuyuan.runtime.runtime_os import RuntimeOS


def resource_client(port):
    client = sys_os_api.APIClient()
    client.set_master(target_ip="127.0.0.1", target_port=port, passwd="123")
    return client


def close_api_client(client):
    try:
        client.poller.unregister(client._zmq_socket)
    except KeyError:
        pass
    client._zmq_socket.close(linger=0)
    client._context.term()


def resource_snapshot(client):
    cluster = client.clst_hal({"get_resource_type": 8, "board_id": 0})
    board = client.clst_hal({"get_resource_type": 9, "board_id": 0})
    assert cluster["error_code"] == 0, cluster
    assert board["error_code"] == 0, board
    task_list = cluster["ret_ctx"]["task_list"]
    core_matrix = board["ret_ctx"]["node_list"][0]["core_list"]
    return {
        "task_ids": [task["task_id"] for task in task_list],
        "used_cores": sum(state == 2 for row in core_matrix for state in row),
    }


def variants(cache_root):
    result = {}
    for manifest_path in sorted(cache_root.glob("variants/*/bundle.json")):
        key = manifest_path.parent.name
        with manifest_path.open(encoding="utf-8") as manifest_file:
            result[key] = json.load(manifest_file)
    return result


def find_variant(cache_root, name_prefix, task_id):
    matches = [
        (key, manifest)
        for key, manifest in variants(cache_root).items()
        if manifest["task_id"] == task_id
        and manifest["name"].startswith(name_prefix)
    ]
    assert len(matches) == 1, matches
    return matches[0]


def runtime(model_path):
    return RuntimeOS(
        snn_impl_path=model_path,
        preserved_neuron_pop_ids=[],
        dt=1,
        batch_size=1,
        offset=(-1, -1, -1),
        tick_len=1,
        tick_len_unit="ms",
    )


def run_case(
    resources,
    cache_root,
    label,
    model_path,
    name_prefix,
    task_id,
    expected_cores,
    ticks,
    hold_dir=None,
):
    before_keys = set(variants(cache_root))
    create_started = time.perf_counter_ns()
    app = runtime(model_path)
    runtime_client, _ = app.get_os()
    create_us = (time.perf_counter_ns() - create_started) // 1000
    try:
        snapshot = resource_snapshot(resources)
        assert snapshot == {
            "task_ids": [task_id],
            "used_cores": expected_cores,
        }, snapshot
        key, manifest = find_variant(cache_root, name_prefix, task_id)
        inferred_outcome = "hit" if key in before_keys else "miss"
        inference_started = time.perf_counter_ns()
        app.reset()
        app.run(time=ticks)
        inference_us = (time.perf_counter_ns() - inference_started) // 1000
        record = {
            "label": label,
            "task_id": task_id,
            "offset": manifest["offset"],
            "cores": expected_cores,
            "ticks": ticks,
            "variant_key": key,
            "inferred_cache_outcome": inferred_outcome,
            "host_create_us": create_us,
            "host_reset_run_us": inference_us,
        }
        print(json.dumps(record, sort_keys=True), flush=True)
        if hold_dir is not None:
            hold_dir.mkdir(parents=True, exist_ok=True)
            (hold_dir / "ready.json").write_text(
                json.dumps(record, sort_keys=True), encoding="utf-8"
            )
            deadline = time.monotonic() + 180
            while not (hold_dir / "continue").exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError("timed out waiting for cache trim gate")
                time.sleep(0.1)
            assert key in variants(cache_root), "active DVS variant was evicted"
        return record
    finally:
        release_started = time.perf_counter_ns()
        app.release()
        release_us = (time.perf_counter_ns() - release_started) // 1000
        close_api_client(runtime_client)
        print(f"case={label} release_us={release_us}", flush=True)
        assert resource_snapshot(resources) == {"task_ids": [], "used_cores": 0}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-port", type=int, default=55089)
    parser.add_argument("--cache-root", type=pathlib.Path, required=True)
    parser.add_argument("--control-dir", type=pathlib.Path, required=True)
    parser.add_argument(
        "--mode", choices=("full", "single-dvs-hit"), default="full"
    )
    parser.add_argument(
        "--dvs-model", default="/tmp/dvsgc81-runtime-config"
    )
    parser.add_argument(
        "--fanout-model",
        default="/tmp/darwin-cluster-dpk-inspect-20260731/config/fanout_f32_local",
    )
    args = parser.parse_args()

    resources = resource_client(args.api_port)
    assert resource_snapshot(resources) == {"task_ids": [], "used_cores": 0}
    if args.mode == "single-dvs-hit":
        record = run_case(
            resources,
            args.cache_root,
            "dvs-fresh-process-hit",
            args.dvs_model,
            "dvs81",
            1,
            77,
            55,
        )
        assert record["inferred_cache_outcome"] == "hit"
        report = {
            "cases": [record],
            "final_variant_keys": sorted(variants(args.cache_root)),
            "final_resources": resource_snapshot(resources),
        }
        args.control_dir.mkdir(parents=True, exist_ok=True)
        (args.control_dir / "report.json").write_text(
            json.dumps(report, indent=2, sort_keys=True), encoding="utf-8"
        )
        close_api_client(resources)
        print("dynamic-cache-single-hit=ok", flush=True)
        return

    records = []
    records.append(
        run_case(
            resources,
            args.cache_root,
            "dvs-cold-held",
            args.dvs_model,
            "dvs81",
            1,
            77,
            55,
            args.control_dir,
        )
    )
    records.append(
        run_case(
            resources,
            args.cache_root,
            "dvs-warm",
            args.dvs_model,
            "dvs81",
            1,
            77,
            55,
        )
    )
    assert records[-1]["variant_key"] == records[0]["variant_key"]
    assert records[-1]["inferred_cache_outcome"] == "hit"

    records.append(
        run_case(
            resources,
            args.cache_root,
            "fanout-cold-evicts-dvs",
            args.fanout_model,
            "fanout",
            2,
            97,
            10,
        )
    )
    assert records[0]["variant_key"] not in variants(args.cache_root)

    records.append(
        run_case(
            resources,
            args.cache_root,
            "dvs-rebuild-evicts-fanout",
            args.dvs_model,
            "dvs81",
            1,
            77,
            55,
        )
    )
    assert records[-1]["inferred_cache_outcome"] == "miss"
    assert records[2]["variant_key"] not in variants(args.cache_root)

    records.append(
        run_case(
            resources,
            args.cache_root,
            "dvs-final-hit",
            args.dvs_model,
            "dvs81",
            1,
            77,
            55,
        )
    )
    assert records[-1]["variant_key"] == records[-2]["variant_key"]
    assert records[-1]["inferred_cache_outcome"] == "hit"
    report = {
        "cases": records,
        "final_variant_keys": sorted(variants(args.cache_root)),
        "final_resources": resource_snapshot(resources),
    }
    args.control_dir.mkdir(parents=True, exist_ok=True)
    (args.control_dir / "report.json").write_text(
        json.dumps(report, indent=2, sort_keys=True), encoding="utf-8"
    )
    close_api_client(resources)
    print("dynamic-cache-hil=ok", flush=True)


if __name__ == "__main__":
    main()
