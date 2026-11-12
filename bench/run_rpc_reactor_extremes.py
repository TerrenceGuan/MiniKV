"""Compare 100 idle connections and the 64 MiB network boundary.

Usage: python3 run_rpc_reactor_extremes.py OLD_BUILD NEW_BUILD OUTPUT_DIR
Both build directories must contain minikv_server and test_rpc_64m_boundary.
"""

import csv
import os
import pathlib
import signal
import socket
import subprocess
import sys
import time


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def sample(pid):
    fields = {}
    for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            fields[key] = value.strip()
    return (int(fields["Threads"]),
            len(list(pathlib.Path(f"/proc/{pid}/fd").iterdir())),
            int(fields["VmRSS"].split()[0]),
            int(fields["VmHWM"].split()[0]))


def ready(process, listen_port):
    until = time.monotonic() + 15
    while time.monotonic() < until:
        if process.poll() is not None:
            raise RuntimeError(f"server exited {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", listen_port), .2):
                return
        except OSError:
            time.sleep(.01)
    raise RuntimeError("server not ready")


def idle(version, root, output, round_number):
    listen_port = port()
    data = output / f"idle-{version}-{round_number}-data"
    data.mkdir()
    log = output / f"idle-{version}-{round_number}.log"
    with log.open("w") as file:
        process = subprocess.Popen([str(root / "minikv_server"),
                                    str(data), str(listen_port), "1", "1",
                                    "--stats"], stdout=file,
                                   stderr=subprocess.STDOUT)
        sockets = []
        try:
            ready(process, listen_port)
            for _ in range(100):
                sockets.append(socket.create_connection(
                    ("127.0.0.1", listen_port), 2))
            time.sleep(.2)
            threads, fds, rss, hwm = sample(process.pid)
        finally:
            for sock in sockets:
                sock.close()
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
    return [version, round_number, len(sockets), threads, fds, rss, hwm,
            process.returncode, str(log)]


def large(version, root, output, round_number):
    log = output / f"large-{version}-{round_number}.log"
    timing = output / f"large-{version}-{round_number}.time"
    with log.open("w") as file:
        process = subprocess.run(
            ["/usr/bin/time", "-f", "%e,%U,%S,%M", "-o", str(timing),
             str(root / "test_rpc_64m_boundary")],
            stdout=file, stderr=subprocess.STDOUT, timeout=60)
    wall, user, system, peak = timing.read_text().strip().split(",")
    return [version, round_number, wall, user, system, peak,
            process.returncode, str(log)]


def main():
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    old, new, output = map(pathlib.Path, sys.argv[1:])
    output.mkdir(parents=True, exist_ok=True)
    versions = (("worker_6c36072", old), ("reactor_current", new))
    scenarios = os.getenv("MINIKV_BENCH_SCENARIOS", "idle,large").split(",")
    if "idle" in scenarios:
        with (output / "idle.csv").open("w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["server", "round", "connections", "threads", "fds",
                             "rss_kb", "hwm_kb", "returncode", "log"])
            for version, root in versions:
                for rep in range(1, 4):
                    row = idle(version, root, output, rep)
                    writer.writerow(row)
                    file.flush()
                    print("idle", row, flush=True)
    if "large" in scenarios:
        with (output / "large.csv").open("w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["server", "round", "wall_s", "user_s", "system_s",
                             "peak_rss_kb", "returncode", "log"])
            for version, root in versions:
                for rep in range(1, 4):
                    row = large(version, root, output, rep)
                    writer.writerow(row)
                    file.flush()
                    print("large", row, flush=True)


if __name__ == "__main__":
    main()
