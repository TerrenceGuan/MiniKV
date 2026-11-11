"""Exercise actual old/new MiniKV binaries in both client/server directions.

Usage: python3 run_binary_compat.py OLD_SERVER OLD_CLI NEW_SERVER NEW_CLI ARTIFACT_DIR
Each run writes its own data and logs. It never removes an existing directory.
"""

import pathlib
import signal
import socket
import subprocess
import sys
import tempfile
import time


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_ready(port, process):
    until = time.monotonic() + 10
    while time.monotonic() < until:
        if process.poll() is not None:
            raise RuntimeError(f"server exited early: {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("server did not listen within 10 seconds")


def run_case(label, server_bin, client_bin, root):
    data_dir = root / (label + "-data")
    data_dir.mkdir()
    port = free_port()
    with (root / (label + "-server.log")).open("w", encoding="utf-8") as log:
        server = subprocess.Popen(
            [str(server_bin), str(data_dir), str(port), "1", "1"],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_ready(port, server)
            def client(*args):
                result = subprocess.run(
                    [str(client_bin), "127.0.0.1", str(port), *args],
                    text=True,
                    capture_output=True,
                    timeout=15,
                )
                if result.returncode != 0:
                    raise RuntimeError(
                        f"{label} {' '.join(args)} failed: "
                        f"{result.stdout} {result.stderr}"
                    )
                return result.stdout.strip()

            put = client("put", "compat-key", "compat-value")
            value = client("get", "compat-key")
            delete = client("delete", "compat-key")
            missing = client("get", "compat-key")
            if (put, value, delete, missing) != (
                "OK", "compat-value", "OK", "(null)"
            ):
                raise RuntimeError(
                    f"{label} unexpected replies: {put!r}, {value!r}, "
                    f"{delete!r}, {missing!r}"
                )
            print(f"{label}: Put/Get/Delete/missing Get passed")
        finally:
            server.send_signal(signal.SIGTERM)
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)


def main():
    if len(sys.argv) != 6:
        raise SystemExit(__doc__)
    old_server, old_cli, new_server, new_cli = map(pathlib.Path, sys.argv[1:5])
    artifact_dir = pathlib.Path(sys.argv[5])
    artifact_dir.mkdir(parents=True, exist_ok=True)
    root = pathlib.Path(tempfile.mkdtemp(prefix="binary-compat-", dir=artifact_dir))
    print(f"artifacts: {root}")
    run_case("new-client-old-server", old_server, new_cli, root)
    run_case("old-client-new-server", new_server, old_cli, root)
    print("RESULT: ALL PASSED")


if __name__ == "__main__":
    main()
