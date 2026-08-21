#!/usr/bin/env python3
import argparse
import json
import struct
from pathlib import Path


FIXED_HEADER_BYTES = 24
CMD_SPIKE = 0
CMD_READ = 1


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-capture", type=Path, required=True)
    parser.add_argument("--candidate-records", type=Path, required=True)
    parser.add_argument("--require-spikes", type=int, default=1)
    return parser.parse_args()


def parse_message(path):
    wire = path.read_bytes()
    if len(wire) < FIXED_HEADER_BYTES:
        raise ValueError(f"short message: {path}")
    total_length, request_count, cmd_type, error_code, board_node_id = struct.unpack_from(
        "<QIIII", wire
    )
    if total_length != len(wire) - 8:
        raise ValueError(f"bad total length: {path}")
    body_offset = FIXED_HEADER_BYTES + request_count * 8
    if body_offset > len(wire):
        raise ValueError(f"truncated request IDs: {path}")
    request_ids = struct.unpack_from(f"<{request_count}Q", wire, FIXED_HEADER_BYTES)
    return {
        "wire": wire,
        "request_ids": request_ids,
        "cmd_type": cmd_type,
        "error_code": error_code,
        "board_node_id": board_node_id,
        "body": wire[body_offset:],
    }


def common_shape(body):
    if len(body) < 12:
        raise ValueError("short common body")
    body_bytes, unit_count = struct.unpack_from("<QI", body)
    if body_bytes != len(body):
        raise ValueError("common body length mismatch")
    offset = 12
    units = []
    for _ in range(unit_count):
        if offset + 12 > len(body):
            raise ValueError("short common unit")
        flit_count, port = struct.unpack_from("<QI", body, offset)
        offset += 12
        flit_bytes = flit_count * 4
        if offset + flit_bytes > len(body):
            raise ValueError("short common flits")
        units.append((port, flit_count))
        offset += flit_bytes
    if offset != len(body):
        raise ValueError("trailing common bytes")
    return units


def one_with_prefix(directory, prefix):
    matches = sorted(directory.glob(f"{prefix}*.bin"))
    if len(matches) != 1:
        raise ValueError(f"expected one {prefix}*.bin in {directory}, got {matches}")
    return matches[0]


def main():
    args = parse_args()
    command_dir = args.baseline_capture / "commands"
    reply_dir = args.baseline_capture / "data-replies"
    candidate_dir = args.candidate_records

    baseline_replies = {}
    for path in reply_dir.glob("*.bin"):
        message = parse_message(path)
        if len(message["request_ids"]) != 1:
            raise ValueError(f"unsupported baseline request count: {path}")
        baseline_replies[message["request_ids"][0]] = (path, message)

    result = {
        "requests_exact": 0,
        "requests_different": [],
        "deterministic_replies_exact": 0,
        "deterministic_replies_different": [],
        "spike_replies_exact": 0,
        "read_replies_same_shape": 0,
        "read_replies_exact": 0,
    }

    requests = sorted(candidate_dir.glob("*-request.bin"))
    for candidate_path in requests:
        sequence = int(candidate_path.name.split("-", 1)[0])
        baseline_path = one_with_prefix(command_dir, f"{sequence:06d}-")
        if candidate_path.read_bytes() == baseline_path.read_bytes():
            result["requests_exact"] += 1
        else:
            result["requests_different"].append(sequence)

    for candidate_path in sorted(candidate_dir.glob("*-reply.bin")):
        sequence = int(candidate_path.name.split("-", 1)[0])
        request_path = candidate_dir / f"{sequence:06d}-request.bin"
        request = parse_message(request_path)
        candidate = parse_message(candidate_path)
        request_id = request["request_ids"][0]
        baseline_path, baseline = baseline_replies[request_id]

        if request["cmd_type"] == CMD_READ:
            if common_shape(candidate["body"]) != common_shape(baseline["body"]):
                raise ValueError(
                    f"READ reply shape changed: {candidate_path} vs {baseline_path}"
                )
            result["read_replies_same_shape"] += 1
            if candidate["wire"] == baseline["wire"]:
                result["read_replies_exact"] += 1
            continue

        if candidate["wire"] == baseline["wire"]:
            result["deterministic_replies_exact"] += 1
            if request["cmd_type"] == CMD_SPIKE:
                result["spike_replies_exact"] += 1
        else:
            result["deterministic_replies_different"].append(
                {
                    "sequence": sequence,
                    "cmd_type": request["cmd_type"],
                    "candidate": str(candidate_path),
                    "baseline": str(baseline_path),
                }
            )

    print(json.dumps(result, indent=2, sort_keys=True))
    if (
        result["requests_different"]
        or result["deterministic_replies_different"]
        or result["spike_replies_exact"] < args.require_spikes
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
