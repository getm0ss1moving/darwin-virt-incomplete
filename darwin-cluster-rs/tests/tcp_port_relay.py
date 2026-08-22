#!/usr/bin/env python3
"""Small bidirectional TCP relay for isolated HIL reply-port wiring.

The relay has no Darwin/DMA knowledge.  It only bridges a host port to the
port published by the existing test container, so an already-running Node can
keep its immutable reply endpoints.
"""

from __future__ import annotations

import argparse
import signal
import socket
import threading


BUFFER_SIZE = 64 * 1024


def copy_stream(source: socket.socket, destination: socket.socket) -> None:
    try:
        while data := source.recv(BUFFER_SIZE):
            destination.sendall(data)
    except (ConnectionError, OSError):
        pass
    finally:
        try:
            destination.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def bridge(client: socket.socket, target: tuple[str, int]) -> None:
    try:
        upstream = socket.create_connection(target, timeout=5.0)
    except OSError:
        client.close()
        return
    client.settimeout(None)
    upstream.settimeout(None)
    reverse = threading.Thread(
        target=copy_stream,
        args=(upstream, client),
        daemon=True,
    )
    reverse.start()
    copy_stream(client, upstream)
    reverse.join(timeout=2.0)
    upstream.close()
    client.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="bidirectional TCP port relay")
    parser.add_argument("--listen-host", default="0.0.0.0")
    parser.add_argument("--listen-port", required=True, type=int)
    parser.add_argument("--target-host", default="127.0.0.1")
    parser.add_argument("--target-port", required=True, type=int)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    stopping = threading.Event()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((args.listen_host, args.listen_port))
    server.listen(16)
    server.settimeout(0.5)

    def stop(_signum: int, _frame: object) -> None:
        stopping.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    print(
        f"relay {args.listen_host}:{args.listen_port} -> "
        f"{args.target_host}:{args.target_port}",
        flush=True,
    )
    try:
        while not stopping.is_set():
            try:
                client, _address = server.accept()
            except socket.timeout:
                continue
            threading.Thread(
                target=bridge,
                args=(client, (args.target_host, args.target_port)),
                daemon=True,
            ).start()
    finally:
        server.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
