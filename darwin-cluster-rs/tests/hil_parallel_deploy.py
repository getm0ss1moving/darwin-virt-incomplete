#!/usr/bin/env python3
"""Measure serial and cross-task Deploy waves against Rust Node directly."""

from __future__ import annotations

import argparse
import json
import statistics
import struct
import time
from pathlib import Path

import zmq


NODE_REPLY = 8
NODE_RESET = 9
RUST_NODE_STATUS = 0x80000001
RUST_DEPLOY_BATCH = 0x80000002
RUST_DEPLOY_BATCH_VERSION = 1


def parse_message(wire: bytes) -> dict[str, object]:
    if len(wire) < 24:
        raise AssertionError(f"short DrwMessage: {len(wire)} bytes")
    total_length, request_count, command, error_code, board_node_id = struct.unpack_from(
        "<QIIII", wire
    )
    assert total_length == len(wire) - 8, (total_length, len(wire))
    body_offset = 24 + request_count * 8
    assert body_offset <= len(wire), (body_offset, len(wire))
    request_ids = list(struct.unpack_from(f"<{request_count}Q", wire, 24))
    return {
        "command": command,
        "error_code": error_code,
        "board_node_id": board_node_id,
        "request_ids": request_ids,
        "body": wire[body_offset:],
    }


def encode_status(request_id: int) -> bytes:
    return struct.pack("<QIIIIQ", 24, 1, RUST_NODE_STATUS, 0, 0, request_id)


def encode_message(command: int, request_ids: list[int], body: bytes = b"") -> bytes:
    total_length = 16 + len(request_ids) * 8 + len(body)
    return (
        struct.pack("<QIIII", total_length, len(request_ids), command, 0, 0)
        + struct.pack(f"<{len(request_ids)}Q", *request_ids)
        + body
    )


def encode_deploy_batch(wires: list[bytes], request_id: int) -> bytes:
    assert len(wires) >= 2
    body_length = 8 + sum(8 + len(wire) for wire in wires)
    output = bytearray(32 + body_length)
    struct.pack_into(
        "<QIIIIQII",
        output,
        0,
        len(output) - 8,
        1,
        RUST_DEPLOY_BATCH,
        0,
        0,
        request_id,
        RUST_DEPLOY_BATCH_VERSION,
        len(wires),
    )
    offset = 40
    for wire in wires:
        struct.pack_into("<Q", output, offset, len(wire))
        offset += 8
        output[offset : offset + len(wire)] = wire
        offset += len(wire)
    assert offset == len(output)
    return bytes(output)


def parse_deploy_batch(body: bytes) -> list[bytes]:
    if len(body) < 8:
        raise AssertionError(f"short RustDeployBatch: {len(body)} bytes")
    version, message_count = struct.unpack_from("<II", body)
    assert version == RUST_DEPLOY_BATCH_VERSION, version
    assert message_count >= 2, message_count
    offset = 8
    messages = []
    for _ in range(message_count):
        length = struct.unpack_from("<Q", body, offset)[0]
        offset += 8
        end = offset + length
        assert end <= len(body), (end, len(body))
        messages.append(body[offset:end])
        offset = end
    assert offset == len(body), (offset, len(body))
    return messages


def load_commands(bundle: Path) -> tuple[bytes, list[bytes], int]:
    manifest = json.loads((bundle / "bundle.json").read_text(encoding="utf-8"))
    commands = manifest["commands"]
    reset = (bundle / commands["node_reset"]).read_bytes()
    deploy = [(bundle / relative).read_bytes() for relative in commands["deploy"]]
    return reset, deploy, int(manifest["task_id"])


def aggregate(samples: list[float]) -> dict[str, float]:
    return {
        "mean_ms": statistics.fmean(samples),
        "median_ms": statistics.median(samples),
        "min_ms": min(samples),
        "max_ms": max(samples),
    }


class NodeClient:
    def __init__(
        self,
        node_endpoint: str,
        reply_bind: str,
        manage_bind: str,
        timeout_ms: int,
    ) -> None:
        self.context = zmq.Context()
        self.replies = self.context.socket(zmq.PULL)
        self.replies.setsockopt(zmq.RCVTIMEO, timeout_ms)
        self.replies.setsockopt(zmq.LINGER, 0)
        self.replies.bind(reply_bind)
        self.manage = self.context.socket(zmq.PULL)
        self.manage.setsockopt(zmq.LINGER, 0)
        self.manage.bind(manage_bind)
        self.commands = self.context.socket(zmq.PUSH)
        self.commands.setsockopt(zmq.LINGER, 0)
        self.commands.connect(node_endpoint)
        time.sleep(0.25)

    def close(self) -> None:
        self.commands.close()
        self.replies.close()
        self.manage.close()
        self.context.term()

    def transact(self, wires: list[bytes]) -> list[dict[str, object]]:
        pending: dict[tuple[int, ...], int] = {}
        requests = [parse_message(wire) for wire in wires]
        for index, request in enumerate(requests):
            identity = tuple(request["request_ids"])
            assert identity not in pending, f"duplicate request identity {identity}"
            pending[identity] = index
            self.commands.send(wires[index])

        replies: list[dict[str, object] | None] = [None] * len(wires)
        for _ in wires:
            reply = parse_message(self.replies.recv())
            identity = tuple(reply["request_ids"])
            assert identity in pending, f"unexpected reply identity {identity}"
            index = pending.pop(identity)
            request_command = requests[index]["command"]
            expected = (
                request_command
                if request_command in (NODE_RESET, RUST_NODE_STATUS)
                else NODE_REPLY
            )
            assert reply["command"] == expected, (reply["command"], expected)
            assert reply["error_code"] == 0, reply
            replies[index] = reply
        return [reply for reply in replies if reply is not None]

    def status(self, request_id: int) -> list[dict[str, int]]:
        reply = self.transact([encode_status(request_id)])[0]
        assert reply["command"] == RUST_NODE_STATUS, reply
        body = reply["body"]
        assert isinstance(body, bytes) and len(body) >= 24
        format_version, flags = struct.unpack_from("<II", body)
        assert format_version == 2 and flags == 0, (format_version, flags)
        task_count = struct.unpack_from("<I", body, 20)[0]
        offset = 24
        tasks = []
        for _ in range(task_count):
            task_id, deploy_commands, _, _, tick_count = struct.unpack_from(
                "<IIIII", body, offset
            )
            tasks.append({"task_id": task_id, "deploy_commands": deploy_commands})
            offset += 56 + tick_count * 8
        assert offset == len(body), (offset, len(body))
        return tasks

    def transact_explicit_deploy(
        self, wires: list[bytes], request_id: int
    ) -> list[dict[str, object]]:
        requests = [parse_message(wire) for wire in wires]
        assert all(request["command"] == 3 for request in requests), requests
        self.commands.send(encode_deploy_batch(wires, request_id))
        outer = parse_message(self.replies.recv())
        assert outer["command"] == RUST_DEPLOY_BATCH, outer
        assert outer["request_ids"] == [request_id], outer
        assert outer["error_code"] == 0, outer
        body = outer["body"]
        assert isinstance(body, bytes)
        replies = [parse_message(wire) for wire in parse_deploy_batch(body)]
        assert len(replies) == len(requests), (len(replies), len(requests))
        pending = {tuple(request["request_ids"]) for request in requests}
        for reply in replies:
            identity = tuple(reply["request_ids"])
            assert identity in pending, (identity, pending)
            pending.remove(identity)
            assert reply["command"] == NODE_REPLY, reply
            assert reply["error_code"] == 0, reply
        assert not pending, pending
        return replies


def deploy_serial(client: NodeClient, commands: tuple[list[bytes], list[bytes]]) -> float:
    started = time.perf_counter_ns()
    for task_commands in commands:
        for wire in task_commands:
            client.transact([wire])
    return (time.perf_counter_ns() - started) / 1e6


def deploy_pipelined(client: NodeClient, commands: tuple[list[bytes], list[bytes]]) -> float:
    assert len(commands[0]) == len(commands[1])
    started = time.perf_counter_ns()
    for wave in zip(*commands, strict=True):
        client.transact(list(wave))
    return (time.perf_counter_ns() - started) / 1e6


def deploy_explicit(
    client: NodeClient,
    commands: tuple[list[bytes], list[bytes]],
    request_id: int,
) -> tuple[float, int]:
    assert len(commands[0]) == len(commands[1])
    started = time.perf_counter_ns()
    for wave in zip(*commands, strict=True):
        client.transact_explicit_deploy(list(wave), request_id)
        request_id += 1
    return (time.perf_counter_ns() - started) / 1e6, request_id


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--node-endpoint", default="tcp://172.31.111.35:9217")
    parser.add_argument("--reply-bind", default="tcp://172.31.111.37:49327")
    parser.add_argument("--manage-bind", default="tcp://172.31.111.37:49328")
    parser.add_argument("--top-bundle", type=Path, required=True)
    parser.add_argument("--bottom-bundle", type=Path, required=True)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--timeout-ms", type=int, default=30_000)
    parser.add_argument("--node-binary-sha256")
    parser.add_argument("--node-max-parallel-batch", type=int, default=1)
    parser.add_argument("--node-batch-wait-us", type=int, default=200)
    parser.add_argument("--wire-recording", action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.warmups < 0 or args.repeats <= 0:
        parser.error("warmups must be non-negative and repeats must be positive")

    top_reset, top_deploy, top_task = load_commands(args.top_bundle)
    _, bottom_deploy, bottom_task = load_commands(args.bottom_bundle)
    expected_status = [
        {"task_id": top_task, "deploy_commands": len(top_deploy)},
        {"task_id": bottom_task, "deploy_commands": len(bottom_deploy)},
    ]
    client = NodeClient(
        args.node_endpoint, args.reply_bind, args.manage_bind, args.timeout_ms
    )
    serial_samples: list[float] = []
    pipelined_samples: list[float] = []
    explicit_samples: list[float] = []
    status_sequence = 1
    batch_sequence = 0x8000000000000001
    final_status: list[dict[str, int]] | None = None
    try:
        for index in range(args.warmups + args.repeats):
            client.transact([top_reset])
            serial = deploy_serial(client, (top_deploy, bottom_deploy))
            assert client.status(status_sequence) == expected_status
            status_sequence += 1

            client.transact([top_reset])
            pipelined = deploy_pipelined(client, (top_deploy, bottom_deploy))
            assert client.status(status_sequence) == expected_status
            status_sequence += 1

            client.transact([top_reset])
            explicit, batch_sequence = deploy_explicit(
                client, (top_deploy, bottom_deploy), batch_sequence
            )
            assert client.status(status_sequence) == expected_status
            status_sequence += 1
            if index >= args.warmups:
                serial_samples.append(serial)
                pipelined_samples.append(pipelined)
                explicit_samples.append(explicit)
    finally:
        try:
            client.transact([top_reset])
            final_status = client.status(status_sequence)
            assert final_status == [], final_status
        finally:
            client.close()

    serial = aggregate(serial_samples)
    pipelined = aggregate(pipelined_samples)
    explicit = aggregate(explicit_samples)
    report = {
        "schema": "darwin.parallel_deploy_hil.v2",
        "date": time.strftime("%Y-%m-%d"),
        "scope": "single Darwin3 board, direct Host to Rust Node",
        "transport": {
            "node_endpoint": args.node_endpoint,
            "reply_bind": args.reply_bind,
            "manage_bind": args.manage_bind,
        },
        "node_config": {
            "max_parallel_batch": args.node_max_parallel_batch,
            "batch_wait_us": args.node_batch_wait_us,
            "wire_recording": args.wire_recording,
        },
        "artifacts": {"node_arm_sha256": args.node_binary_sha256},
        "tasks": expected_status,
        "deploy_parts_per_task": len(top_deploy),
        "deploy_bytes_per_task": [sum(map(len, top_deploy)), sum(map(len, bottom_deploy))],
        "warmups": args.warmups,
        "repeats": args.repeats,
        "serial_samples_ms": serial_samples,
        "pipelined_samples_ms": pipelined_samples,
        "explicit_samples_ms": explicit_samples,
        "serial": serial,
        "pipelined": pipelined,
        "explicit": explicit,
        "pipelined_speedup_mean": serial["mean_ms"] / pipelined["mean_ms"],
        "explicit_speedup_mean": serial["mean_ms"] / explicit["mean_ms"],
        "final_status": final_status,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
