#!/usr/bin/env python3
"""Record calls made by the compiled RuntimeOS without opening a network socket."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import tempfile
from pathlib import Path

import numpy as np
import sys_os_api


CALLS = []
GLOBAL_MAP_OUTPUT = None


class RecordingClient:
    def __init__(self, *args, **kwargs):
        CALLS.append({"method": "init", "args": args, "kwargs": kwargs})
        self.next_spike_id = 1

    def task_create(self, **kwargs):
        recorded = dict(kwargs)
        global_map = recorded.pop("global_neuron_id_map", {})
        recorded["global_neuron_id_map_count"] = len(global_map)
        if global_map:
            keys = [int(key) for key in global_map]
            recorded["global_neuron_id_map_range"] = [min(keys), max(keys)]
            encoded = json.dumps(
                global_map, sort_keys=True, separators=(",", ":")
            ).encode()
            recorded["global_neuron_id_map_json_bytes"] = len(encoded)
            recorded["global_neuron_id_map_sha256"] = hashlib.sha256(encoded).hexdigest()
            if GLOBAL_MAP_OUTPUT is not None:
                GLOBAL_MAP_OUTPUT.write_bytes(encoded)
        CALLS.append({"method": "task_create", "kwargs": recorded})
        return 1

    def task_release(self, **kwargs):
        CALLS.append({"method": "task_release", "kwargs": kwargs})
        return 0

    def task_set_tick_len(self, **kwargs):
        CALLS.append({"method": "task_set_tick_len", "kwargs": kwargs})
        return 0

    def core_reset(self, **kwargs):
        CALLS.append({"method": "core_reset", "kwargs": kwargs})
        return 0

    def core_state_write(self, state, **kwargs):
        CALLS.append(
            {
                "method": "core_state_write",
                "kwargs": kwargs,
                "state_type": type(state).__name__,
            }
        )
        return 0

    def task_input_spike(self, spikes, **kwargs):
        shape = list(spikes.shape) if isinstance(spikes, np.ndarray) else None
        CALLS.append(
            {
                "method": "task_input_spike",
                "kwargs": kwargs,
                "shape": shape,
                "tick_lengths": [len(tick) for tick in spikes],
            }
        )
        spike_id = self.next_spike_id
        self.next_spike_id += 1
        return spike_id

    def task_output_spike(self, **kwargs):
        CALLS.append({"method": "task_output_spike", "kwargs": kwargs})
        return [[] for _ in range(int(kwargs.get("time", 0)))]


def main() -> int:
    global GLOBAL_MAP_OUTPUT
    parser = argparse.ArgumentParser()
    parser.add_argument("model_path", type=Path)
    parser.add_argument("--global-map-output", type=Path)
    args = parser.parse_args()
    model_path = args.model_path.resolve()
    GLOBAL_MAP_OUTPUT = args.global_map_output
    sys_os_api.APIClient = RecordingClient

    with tempfile.TemporaryDirectory(prefix="runtime-os-call-probe-") as temporary:
        os.chdir(temporary)
        Path("config_os.json").write_text(
            json.dumps(
                {
                    "task_server_ip": "127.0.0.1",
                    "task_server_port": 1,
                    "app_server_ip": "127.0.0.1",
                    "app_server_port": 1,
                    "app_id": 7,
                    "target_id": 7,
                    "self_id": 7,
                }
            ),
            encoding="utf-8",
        )
        from wuyuan.runtime.runtime_os import RuntimeOS

        runtime = RuntimeOS(
            snn_impl_path=str(model_path),
            preserved_neuron_pop_ids=[],
            dt=1,
            batch_size=1,
            tick_len=1,
            tick_len_unit="ms",
        )
        runtime.reset()
        runtime.run(time=1)
        runtime.run(time=2, keep_last_data=True)
        runtime.run(time=3, keep_last_data=True)
        runtime.release()
    print(json.dumps(CALLS, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
