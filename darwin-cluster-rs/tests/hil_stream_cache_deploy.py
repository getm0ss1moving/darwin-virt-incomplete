#!/usr/bin/env python3
"""Measure bounded cold streaming and warm Node-side Deploy replay."""

from __future__ import annotations

import argparse
import hashlib
import json
import statistics
import struct
import time
from dataclasses import dataclass
from pathlib import Path

from hil_parallel_deploy import (
    NODE_RESET,
    RUST_NODE_STATUS,
    NodeClient,
    encode_deploy_batch,
    encode_message,
    load_commands,
    parse_deploy_batch,
    parse_message,
)


NODE_REPLY = 8
RUST_DEPLOY_STREAM = 0x80000003
RUST_CACHED_DEPLOY = 0x80000004
RUST_DEPLOY_STREAM_LEGACY_VERSION = 1
RUST_DEPLOY_STREAM_VERSION = 2
RUST_CACHED_DEPLOY_LEGACY_VERSION = 1
RUST_CACHED_DEPLOY_VERSION = 2
CACHE_MISS = 3
LEGACY_CACHE_KEY_DOMAIN = b"darwin-node-deploy-cache-key-v1\0"
TEMPLATE_KEY_DOMAIN = b"darwin-node-deploy-template-key-v1\0"
WRITE_PACKAGE_BYTES = 16


@dataclass
class DeployUnit:
    port: int
    flit_count: int
    flit_bytes: memoryview


@dataclass
class DeploySource:
    request_ids: list[int]
    board_node_id: int
    task_id: int
    raw_body: bytes
    enable_body: bytes
    disable_body: bytes
    enable_units: list[DeployUnit]
    disable_units: list[DeployUnit]
    deploy_units: list[DeployUnit]
    sync_targets: bytes


@dataclass
class WireStats:
    messages: int = 0
    bytes: int = 0
    max_message_bytes: int = 0

    def add(self, wire: bytes) -> None:
        self.messages += 1
        self.bytes += len(wire)
        self.max_message_bytes = max(self.max_message_bytes, len(wire))

    def merge(self, other: WireStats) -> None:
        self.messages += other.messages
        self.bytes += other.bytes
        self.max_message_bytes = max(
            self.max_message_bytes, other.max_message_bytes
        )

    def as_dict(self) -> dict[str, int]:
        return {
            "messages": self.messages,
            "bytes": self.bytes,
            "max_message_bytes": self.max_message_bytes,
        }


def parse_common_body(body: bytes, offset: int) -> tuple[bytes, list[DeployUnit], int]:
    assert offset + 12 <= len(body), (offset, len(body))
    declared, unit_count = struct.unpack_from("<QI", body, offset)
    end = offset + declared
    assert declared >= 12 and end <= len(body), (declared, offset, len(body))
    cursor = offset + 12
    units = []
    view = memoryview(body)
    for _ in range(unit_count):
        flit_count, port = struct.unpack_from("<QI", body, cursor)
        cursor += 12
        flit_end = cursor + flit_count * 4
        assert flit_end <= end, (flit_end, end)
        units.append(DeployUnit(port, flit_count, view[cursor:flit_end]))
        cursor = flit_end
    assert cursor == end, (cursor, end)
    return body[offset:end], units, end


def parse_deploy_source(wire: bytes) -> DeploySource:
    message = parse_message(wire)
    assert message["command"] == 3, message
    request_ids = message["request_ids"]
    body = message["body"]
    assert isinstance(request_ids, list) and request_ids
    assert isinstance(body, bytes)
    enable, enable_units, offset = parse_common_body(body, 0)
    disable, disable_units, offset = parse_common_body(body, offset)
    _, deploy_units, offset = parse_common_body(body, offset)
    sync_count = struct.unpack_from("<I", body, offset)[0]
    sync_end = offset + 4 + sync_count * 20
    assert sync_end == len(body), (sync_end, len(body))
    assert deploy_units and len(deploy_units) <= 8
    assert all(
        unit.flit_count and unit.flit_count % 4 == 0 for unit in deploy_units
    )
    return DeploySource(
        request_ids=request_ids,
        board_node_id=int(message["board_node_id"]),
        task_id=(request_ids[0] >> 50) & 0x1FFF,
        raw_body=body,
        enable_body=enable,
        disable_body=disable,
        enable_units=enable_units,
        disable_units=disable_units,
        deploy_units=deploy_units,
        sync_targets=body[offset + 4 : sync_end],
    )


def encode_stream_begin(
    stream_id: int, sources: list[DeploySource], stream_version: int
) -> bytes:
    output = bytearray(
        struct.pack("<IIQII", stream_version, 1, stream_id, len(sources), 0)
    )
    for source in sources:
        sync_count = len(source.sync_targets) // 20
        output.extend(
            struct.pack(
                "<IIIIQQQII",
                len(source.request_ids),
                len(source.deploy_units),
                source.board_node_id,
                0,
                len(source.raw_body),
                len(source.enable_body),
                len(source.disable_body),
                sync_count,
                0,
            )
        )
        if stream_version == RUST_DEPLOY_STREAM_VERSION:
            output.extend(
                struct.pack(
                    "<II32s32s",
                    1,
                    0,
                    deploy_template_key(source),
                    legacy_deploy_cache_key(source),
                )
            )
        output.extend(struct.pack(f"<{len(source.request_ids)}Q", *source.request_ids))
        output.extend(source.enable_body)
        output.extend(source.disable_body)
        for unit in source.deploy_units:
            output.extend(struct.pack("<IIQ", unit.port, 0, unit.flit_count))
        output.extend(source.sync_targets)
    return bytes(output)


def encode_stream_data(
    stream_id: int,
    chunk_index: int,
    chunks: list[tuple[int, int, int, memoryview]],
    stream_version: int,
) -> bytes:
    output = bytearray(
        struct.pack("<IIQII", stream_version, 2, stream_id, chunk_index, len(chunks))
    )
    for message_index, unit_index, flit_offset, flits in chunks:
        assert len(flits) and len(flits) % WRITE_PACKAGE_BYTES == 0
        output.extend(
            struct.pack(
                "<IIQQ",
                message_index,
                unit_index,
                flit_offset,
                len(flits) // 4,
            )
        )
        output.extend(flits)
    return bytes(output)


def encode_stream_control(
    stream_id: int, operation: int, stream_version: int
) -> bytes:
    return struct.pack("<IIQQ", stream_version, operation, stream_id, 0)


def parse_stream_reply(
    body: bytes, expected_operation: int, expected_stream_id: int
) -> list[bytes]:
    assert len(body) >= 24
    version, operation, stream_id, message_count, reserved = struct.unpack_from(
        "<IIQII", body
    )
    assert version in (
        RUST_DEPLOY_STREAM_LEGACY_VERSION,
        RUST_DEPLOY_STREAM_VERSION,
    ), version
    assert (operation, stream_id, reserved) == (
        expected_operation,
        expected_stream_id,
        0,
    )
    offset = 24
    messages = []
    for _ in range(message_count):
        length = struct.unpack_from("<Q", body, offset)[0]
        offset += 8
        end = offset + length
        assert end <= len(body)
        messages.append(body[offset:end])
        offset = end
    assert offset == len(body)
    return messages


def legacy_deploy_cache_key(source: DeploySource) -> bytes:
    digest = hashlib.sha256()
    digest.update(LEGACY_CACHE_KEY_DOMAIN)
    digest.update(struct.pack("<IIQ", source.task_id, source.board_node_id, len(source.raw_body)))
    digest.update(source.raw_body)
    return digest.digest()


def deploy_template_key(source: DeploySource) -> bytes:
    digest = hashlib.sha256()
    digest.update(TEMPLATE_KEY_DOMAIN)
    for phase, units in enumerate(
        (source.enable_units, source.disable_units, source.deploy_units), start=1
    ):
        digest.update(struct.pack("<BI", phase, len(units)))
        for unit in units:
            digest.update(struct.pack("<Q", unit.flit_count))
            digest.update(unit.flit_bytes)
    return digest.digest()


def encode_cached_deploy(
    sources: list[DeploySource], version: int = RUST_CACHED_DEPLOY_VERSION
) -> bytes:
    assert version in (RUST_CACHED_DEPLOY_LEGACY_VERSION, RUST_CACHED_DEPLOY_VERSION)
    output = bytearray(struct.pack("<II", version, len(sources)))
    for source in sources:
        cache_key = (
            legacy_deploy_cache_key(source)
            if version == RUST_CACHED_DEPLOY_LEGACY_VERSION
            else deploy_template_key(source)
        )
        output.extend(
            struct.pack(
                "<II32s",
                source.board_node_id,
                len(source.request_ids),
                cache_key,
            )
        )
        if version == RUST_CACHED_DEPLOY_VERSION:
            sync_count = len(source.sync_targets) // 20
            output.extend(
                struct.pack(
                    "<IIII",
                    len(source.enable_units),
                    len(source.disable_units),
                    len(source.deploy_units),
                    sync_count,
                )
            )
            for units in (
                source.enable_units,
                source.disable_units,
                source.deploy_units,
            ):
                output.extend(struct.pack(f"<{len(units)}I", *(u.port for u in units)))
            output.extend(source.sync_targets)
        output.extend(struct.pack(f"<{len(source.request_ids)}Q", *source.request_ids))
    return bytes(output)


def validate_children(requests: list[bytes], replies: list[bytes]) -> None:
    expected = {
        (tuple(parse_message(request)["request_ids"]), parse_message(request)["board_node_id"])
        for request in requests
    }
    assert len(expected) == len(requests)
    for wire in replies:
        reply = parse_message(wire)
        identity = (tuple(reply["request_ids"]), reply["board_node_id"])
        assert identity in expected, (identity, expected)
        expected.remove(identity)
        assert reply["command"] == NODE_REPLY and reply["error_code"] == 0, reply
    assert not expected, expected


class OptimizedNodeClient(NodeClient):
    def __init__(self, *args, stream_version: int, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.private_request_id = 0x8000000000001000
        self.stream_version = stream_version

    def next_private_request_id(self) -> int:
        request_id = self.private_request_id
        self.private_request_id += 1
        return request_id

    def stream_command(
        self, board_node_id: int, stream_id: int, operation: int, body: bytes
    ) -> tuple[list[bytes], bytes]:
        request_id = self.next_private_request_id()
        wire = encode_message(RUST_DEPLOY_STREAM, [request_id], body)
        self.commands.send(wire)
        reply = parse_message(self.replies.recv())
        assert reply["command"] == RUST_DEPLOY_STREAM, reply
        assert reply["request_ids"] == [request_id], reply
        assert reply["board_node_id"] == board_node_id, reply
        assert reply["error_code"] == 0, reply
        reply_body = reply["body"]
        assert isinstance(reply_body, bytes)
        return parse_stream_reply(reply_body, operation, stream_id), wire

    def deploy_stream_wave(
        self, request_wires: list[bytes], chunk_bytes: int
    ) -> WireStats:
        sources = [parse_deploy_source(wire) for wire in request_wires]
        assert len({source.board_node_id for source in sources}) == 1
        board_node_id = sources[0].board_node_id
        stream_id = self.next_private_request_id()
        stats = WireStats()
        began = False
        try:
            _, wire = self.stream_command(
                board_node_id,
                stream_id,
                1,
                encode_stream_begin(stream_id, sources, self.stream_version),
            )
            stats.add(wire)
            began = True
            positions = [[0, 0] for _ in sources]
            chunk_index = 0
            while any(
                position[0] < len(source.deploy_units)
                for position, source in zip(positions, sources)
            ):
                used_ports: set[int] = set()
                chunks = []
                for message_index, (position, source) in enumerate(zip(positions, sources)):
                    unit_index, byte_offset = position
                    if unit_index >= len(source.deploy_units):
                        continue
                    unit = source.deploy_units[unit_index]
                    if unit.port in used_ports:
                        continue
                    used_ports.add(unit.port)
                    remaining = len(unit.flit_bytes) - byte_offset
                    take = min(remaining, chunk_bytes)
                    chunks.append(
                        (
                            message_index,
                            unit_index,
                            byte_offset // 4,
                            unit.flit_bytes[byte_offset : byte_offset + take],
                        )
                    )
                    byte_offset += take
                    if byte_offset == len(unit.flit_bytes):
                        position[0] += 1
                        position[1] = 0
                    else:
                        position[1] = byte_offset
                assert chunks
                _, wire = self.stream_command(
                    board_node_id,
                    stream_id,
                    2,
                    encode_stream_data(
                        stream_id, chunk_index, chunks, self.stream_version
                    ),
                )
                stats.add(wire)
                chunk_index += 1
            nested, wire = self.stream_command(
                board_node_id,
                stream_id,
                3,
                encode_stream_control(stream_id, 3, self.stream_version),
            )
            stats.add(wire)
            validate_children(request_wires, nested)
            began = False
            return stats
        finally:
            if began:
                try:
                    self.stream_command(
                        board_node_id,
                        stream_id,
                        4,
                        encode_stream_control(stream_id, 4, self.stream_version),
                    )
                except Exception:
                    pass

    def cached_wave(
        self,
        request_wires: list[bytes],
        cache_version: int = RUST_CACHED_DEPLOY_VERSION,
    ) -> tuple[bool, WireStats]:
        sources = [parse_deploy_source(wire) for wire in request_wires]
        request_id = self.next_private_request_id()
        wire = encode_message(
            RUST_CACHED_DEPLOY,
            [request_id],
            encode_cached_deploy(sources, cache_version),
        )
        stats = WireStats()
        stats.add(wire)
        self.commands.send(wire)
        reply = parse_message(self.replies.recv())
        assert reply["command"] == RUST_CACHED_DEPLOY, reply
        assert reply["request_ids"] == [request_id], reply
        if reply["error_code"] == CACHE_MISS:
            assert reply["body"] == b"", reply
            return False, stats
        assert reply["error_code"] == 0, reply
        body = reply["body"]
        assert isinstance(body, bytes)
        nested = parse_deploy_batch(body)
        validate_children(request_wires, nested)
        return True, stats


def deploy_explicit(
    client: NodeClient, commands: tuple[list[bytes], list[bytes]], request_id: int
) -> tuple[float, int, WireStats]:
    stats = WireStats()
    started = time.perf_counter_ns()
    for wave in zip(*commands, strict=True):
        encoded = encode_deploy_batch(list(wave), request_id)
        stats.add(encoded)
        client.transact_explicit_deploy(list(wave), request_id)
        request_id += 1
    return (time.perf_counter_ns() - started) / 1e6, request_id, stats


def deploy_streamed(
    client: OptimizedNodeClient,
    commands: tuple[list[bytes], list[bytes]],
    chunk_bytes: int,
) -> tuple[float, WireStats]:
    stats = WireStats()
    started = time.perf_counter_ns()
    for wave in zip(*commands, strict=True):
        stats.merge(client.deploy_stream_wave(list(wave), chunk_bytes))
    return (time.perf_counter_ns() - started) / 1e6, stats


def deploy_cached(
    client: OptimizedNodeClient,
    commands: tuple[list[bytes], list[bytes]],
    cache_version: int,
) -> tuple[float, WireStats]:
    stats = WireStats()
    started = time.perf_counter_ns()
    for wave in zip(*commands, strict=True):
        hit, wave_stats = client.cached_wave(list(wave), cache_version)
        assert hit
        stats.merge(wave_stats)
    return (time.perf_counter_ns() - started) / 1e6, stats


def aggregate(samples: list[float]) -> dict[str, float]:
    return {
        "mean_ms": statistics.fmean(samples),
        "median_ms": statistics.median(samples),
        "min_ms": min(samples),
        "max_ms": max(samples),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--node-endpoint", default="tcp://172.31.111.35:9217")
    parser.add_argument("--reply-bind", default="tcp://172.31.111.37:49327")
    parser.add_argument("--manage-bind", default="tcp://172.31.111.37:49328")
    parser.add_argument("--top-bundle", type=Path, required=True)
    parser.add_argument("--bottom-bundle", type=Path, required=True)
    parser.add_argument("--chunk-bytes", type=int, default=1024 * 1024)
    parser.add_argument(
        "--stream-version",
        type=int,
        choices=(RUST_DEPLOY_STREAM_LEGACY_VERSION, RUST_DEPLOY_STREAM_VERSION),
        default=RUST_DEPLOY_STREAM_VERSION,
    )
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument(
        "--cached-deploy-version",
        type=int,
        choices=(RUST_CACHED_DEPLOY_LEGACY_VERSION, RUST_CACHED_DEPLOY_VERSION),
        default=RUST_CACHED_DEPLOY_VERSION,
    )
    parser.add_argument("--timeout-ms", type=int, default=30_000)
    parser.add_argument("--node-binary-sha256", required=True)
    parser.add_argument("--node-cache-bytes", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.chunk_bytes < WRITE_PACKAGE_BYTES or args.chunk_bytes % WRITE_PACKAGE_BYTES:
        parser.error("chunk-bytes must be a positive multiple of 16")
    if args.warmups < 0 or args.repeats <= 0:
        parser.error("warmups must be non-negative and repeats must be positive")

    reset, top_deploy, top_task = load_commands(args.top_bundle)
    _, bottom_deploy, bottom_task = load_commands(args.bottom_bundle)
    commands = (top_deploy, bottom_deploy)
    assert len(top_deploy) == len(bottom_deploy)
    expected_status = [
        {"task_id": top_task, "deploy_commands": len(top_deploy)},
        {"task_id": bottom_task, "deploy_commands": len(bottom_deploy)},
    ]
    client = OptimizedNodeClient(
        args.node_endpoint,
        args.reply_bind,
        args.manage_bind,
        args.timeout_ms,
        stream_version=args.stream_version,
    )
    batch_request_id = 0x8000000000000001
    status_request_id = 1
    explicit_samples = []
    streamed_samples = []
    cached_samples = []
    wire_stats: dict[str, dict[str, int]] = {}
    final_status = None
    try:
        client.transact([reset])
        hit, initial_lookup = client.cached_wave(
            [top_deploy[0], bottom_deploy[0]], args.cached_deploy_version
        )
        assert not hit
        assert client.status(status_request_id) == []
        status_request_id += 1

        initial_stream_ms, initial_stream_stats = deploy_streamed(
            client, commands, args.chunk_bytes
        )
        assert client.status(status_request_id) == expected_status
        status_request_id += 1
        client.transact([reset])
        initial_cached_ms, initial_cached_stats = deploy_cached(
            client, commands, args.cached_deploy_version
        )
        assert client.status(status_request_id) == expected_status
        status_request_id += 1

        for index in range(args.warmups + args.repeats):
            client.transact([reset])
            explicit_ms, batch_request_id, explicit_stats = deploy_explicit(
                client, commands, batch_request_id
            )
            assert client.status(status_request_id) == expected_status
            status_request_id += 1

            client.transact([reset])
            streamed_ms, streamed_stats = deploy_streamed(
                client, commands, args.chunk_bytes
            )
            assert client.status(status_request_id) == expected_status
            status_request_id += 1

            client.transact([reset])
            cached_ms, cached_stats = deploy_cached(
                client, commands, args.cached_deploy_version
            )
            assert client.status(status_request_id) == expected_status
            status_request_id += 1
            if index >= args.warmups:
                explicit_samples.append(explicit_ms)
                streamed_samples.append(streamed_ms)
                cached_samples.append(cached_ms)
                wire_stats = {
                    "explicit": explicit_stats.as_dict(),
                    "streamed": streamed_stats.as_dict(),
                    "cached": cached_stats.as_dict(),
                }
    finally:
        try:
            client.transact([reset])
            final_status = client.status(status_request_id)
            assert final_status == [], final_status
        finally:
            client.close()

    explicit = aggregate(explicit_samples)
    streamed = aggregate(streamed_samples)
    cached = aggregate(cached_samples)
    report = {
        "schema": "darwin.stream-cache-deploy-hil.v2",
        "date": time.strftime("%Y-%m-%d"),
        "scope": "single Darwin3 board, direct Host to Rust Node",
        "node": {
            "binary_sha256": args.node_binary_sha256,
            "deploy_cache_bytes": args.node_cache_bytes,
            "wire_recording": False,
        },
        "transport": {
            "node_endpoint": args.node_endpoint,
            "reply_bind": args.reply_bind,
            "manage_bind": args.manage_bind,
        },
        "tasks": expected_status,
        "deploy_parts_per_task": len(top_deploy),
        "deploy_stream_protocol_version": args.stream_version,
        "cached_deploy_protocol_version": args.cached_deploy_version,
        "deploy_bytes_per_task": [sum(map(len, top_deploy)), sum(map(len, bottom_deploy))],
        "chunk_bytes_per_task": args.chunk_bytes,
        "warmups": args.warmups,
        "repeats": args.repeats,
        "initial_cache_validation": {
            "cold_lookup_missed_before_dma": True,
            "lookup_wire": initial_lookup.as_dict(),
            "streamed_fill_ms": initial_stream_ms,
            "streamed_fill_wire": initial_stream_stats.as_dict(),
            "cached_replay_after_node_reset_ms": initial_cached_ms,
            "cached_replay_wire": initial_cached_stats.as_dict(),
        },
        "explicit_samples_ms": explicit_samples,
        "streamed_samples_ms": streamed_samples,
        "cached_samples_ms": cached_samples,
        "explicit": explicit,
        "streamed": streamed,
        "cached": cached,
        "wire_stats_per_deployment": wire_stats,
        "streamed_speedup_over_explicit_mean": explicit["mean_ms"] / streamed["mean_ms"],
        "cached_speedup_over_explicit_mean": explicit["mean_ms"] / cached["mean_ms"],
        "cached_host_bytes_reduction": wire_stats["explicit"]["bytes"]
        / wire_stats["cached"]["bytes"],
        "final_status": final_status,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
