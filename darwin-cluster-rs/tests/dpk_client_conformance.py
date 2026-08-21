#!/usr/bin/env python3
"""Exercise the Rust app control plane through the official wuyuan DPK client."""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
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
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate()
            raise RuntimeError(
                f"Rust app service exited with {process.returncode}:\n{stdout}\n{stderr}"
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return
        except OSError:
            time.sleep(0.02)
    raise TimeoutError(f"Rust app service did not listen on port {port}")


def write_fixture(root: Path) -> Path:
    source = root / "source"
    (source / "META-INF").mkdir(parents=True)
    (source / "script").mkdir()
    (source / "META-INF" / "configure.json").write_text(
        json.dumps({"entry": "./script/main.py"}), encoding="utf-8"
    )
    (source / "script" / "main.py").write_text(
        """import json
import os
import time
from pathlib import Path

config = json.loads(Path("config_os.json").read_text(encoding="utf-8"))
Path("started.json").write_text(
    json.dumps({"config": config, "pid": os.getpid()}), encoding="utf-8"
)
time.sleep(60)
""",
        encoding="utf-8",
    )
    archive = root / "fixture.dpk"
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as output:
        for path in sorted(source.rglob("*")):
            if path.is_file():
                output.write(path, path.relative_to(source).as_posix())
    return archive


def wait_for_file(path: Path) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if path.is_file():
            return
        time.sleep(0.02)
    raise TimeoutError(f"application did not create {path}")


def process_is_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


def stop_process(process: subprocess.Popen[str]) -> tuple[str, str]:
    if process.poll() is None:
        process.terminate()
        try:
            return process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
    return process.communicate(timeout=5)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve()

    with tempfile.TemporaryDirectory(prefix="darwin-dpk-conformance-") as temporary:
        root = Path(temporary)
        archive = write_fixture(root)
        rpc_port = reserve_port()
        app_port = reserve_port()
        state_root = root / "state"
        config_path = root / "app-config.json"
        config_path.write_text(
            json.dumps(
                {
                    "state_root": str(state_root),
                    "board_id": 0,
                    "api_ip": "127.0.0.1",
                    "api_port": rpc_port,
                    "public_ip": "127.0.0.1",
                    "port_start": app_port,
                    "port_end": app_port,
                    "python_executable": sys.executable,
                    "max_upload_bytes": 16 * 1024 * 1024,
                    "max_extracted_bytes": 32 * 1024 * 1024,
                    "startup_grace_ms": 25,
                    "shutdown_grace_ms": 500,
                }
            ),
            encoding="utf-8",
        )

        process = subprocess.Popen(
            [
                str(binary),
                "app-rpc-serve",
                f"tcp://127.0.0.1:{rpc_port}",
                str(config_path),
            ],
            cwd=root,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        app_pid: int | None = None
        try:
            wait_for_listener(rpc_port, process)
            client = DPK("123", "127.0.0.1", rpc_port)
            install_result = client.install(str(archive), board_id=0)
            if not isinstance(install_result, tuple) or len(install_result) != 2:
                raise AssertionError(f"unexpected DPK.install result: {install_result!r}")
            app_info, app_id = install_result
            if app_id != 1:
                raise AssertionError(f"unexpected app ID: {app_id!r}")
            expected_url = f"http://127.0.0.1:{app_port}"
            if app_info != [expected_url, "", 0]:
                raise AssertionError(f"unexpected app info: {app_info!r}")

            started_path = state_root / "work_1" / "dpk" / "script" / "started.json"
            wait_for_file(started_path)
            started = json.loads(started_path.read_text(encoding="utf-8"))
            app_pid = int(started["pid"])
            runtime_config = started["config"]

            # wuyuan 1.0.0 does not initialize APIClient._app_id when no local
            # config_os.json exists, nor update it after DPK.install().
            client.darwin_os._assign_app(app_id)
            ports = client.get_port()
            if ports != [app_port]:
                raise AssertionError(f"unexpected mapped ports: {ports!r}")
            expected_config = {
                "app_id": 1,
                "app_ports": [app_port],
                "task_server_ip": "127.0.0.1",
                "task_server_port": rpc_port,
                "app_server_ip": "127.0.0.1",
                "app_server_port": rpc_port,
            }
            for key, expected in expected_config.items():
                if runtime_config.get(key) != expected:
                    raise AssertionError(
                        f"config_os field {key!r}: {runtime_config.get(key)!r} != {expected!r}"
                    )

            client.uninstall(app_id)
            deadline = time.monotonic() + 5
            while process_is_alive(app_pid) and time.monotonic() < deadline:
                time.sleep(0.02)
            if process_is_alive(app_pid):
                raise AssertionError(f"DPK entry process {app_pid} survived uninstall")

            catalog = json.loads((state_root / "apps.json").read_text(encoding="utf-8"))
            record = catalog["apps"][0]
            if record["phase"] != "uninstalled" or record["ports"]:
                raise AssertionError(f"unexpected final app catalog: {record!r}")
            print(
                json.dumps(
                    {
                        "status": "pass",
                        "client": "wuyuan.dpk.dpk.DPK",
                        "app_id": app_id,
                        "app_url": app_info[0],
                        "ports": ports,
                        "entry_pid": app_pid,
                        "final_phase": record["phase"],
                        "dpk_sha256": record["dpk_sha256"],
                    },
                    indent=2,
                )
            )
        finally:
            if app_pid is None:
                for started_path in state_root.glob("work_*/dpk/script/started.json"):
                    try:
                        app_pid = int(
                            json.loads(started_path.read_text(encoding="utf-8"))["pid"]
                        )
                        break
                    except (KeyError, OSError, TypeError, ValueError, json.JSONDecodeError):
                        pass
            if app_pid is not None and process_is_alive(app_pid):
                try:
                    os.killpg(app_pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            stdout, stderr = stop_process(process)
            if process.returncode not in (0, -signal.SIGTERM):
                print(stdout, file=sys.stderr)
                print(stderr, file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
