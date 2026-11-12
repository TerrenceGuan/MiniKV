"""Correlate client failure phases with server admission and listen queue.

Usage: python3 run_rpc_failure_diagnostic.py SERVER BENCH OUTPUT_DIR
Each row starts a new Release server and runs a 2 s 64 B workload.
"""

import csv
import pathlib
import re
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
            raise RuntimeError("server exited before listen")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.02)
    raise RuntimeError("server did not listen")


def listen_queue(port):
    for line in pathlib.Path("/proc/net/tcp").read_text().splitlines()[1:]:
        fields = line.split()
        if fields[3] == "0A" and int(fields[1].split(":")[1], 16) == port:
            return int(fields[4].split(":")[1], 16)
    return 0


def process_load(pid):
    try:
        status = pathlib.Path(f"/proc/{pid}/status").read_text().splitlines()
        fields = {line.split(":", 1)[0]: line.split(":", 1)[1].strip()
                  for line in status if ":" in line}
        return int(fields["Threads"]), len(list(pathlib.Path(f"/proc/{pid}/fd").iterdir()))
    except FileNotFoundError:
        return 0, 0


def fields(line):
    return {key: float(value) for key, value in re.findall(
        r"([a-z0-9_]+)=([0-9.eE+-]+)", line)}


def one_case(server_binary, bench, root, protocol, mode, threads, rep):
    label = f"{protocol}-{mode}-{threads}-round{rep}"
    data = root / (label + "-data")
    data.mkdir()
    log_path = root / (label + "-server.log")
    port = free_port()
    with log_path.open("w") as log:
        server = subprocess.Popen(
            [str(server_binary), str(data), str(port), "1", "1", "--stats"],
            stdout=log, stderr=subprocess.STDOUT)
        try:
            wait_ready(port, server)
            process = subprocess.Popen(
                [str(bench), "127.0.0.1", str(port), protocol, mode,
                 str(threads), "64", "1", label, "2000"],
                text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            queue_peak = thread_peak = fd_peak = 0
            until = time.monotonic() + 40
            while process.poll() is None:
                queue_peak = max(queue_peak, listen_queue(port))
                current_threads, current_fds = process_load(server.pid)
                thread_peak = max(thread_peak, current_threads)
                fd_peak = max(fd_peak, current_fds)
                if time.monotonic() > until:
                    process.kill()
                    raise RuntimeError(f"benchmark timed out: {label}")
                time.sleep(0.005)
            output, errors = process.communicate()
            (root / (label + "-client.log")).write_text(
                output + errors, encoding="utf-8")
        finally:
            server.send_signal(signal.SIGTERM)
            try:
                server.wait(timeout=15)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)
                raise RuntimeError(f"server did not stop: {label}")
    bench_values = output.strip().split(",")
    if len(bench_values) != 14:
        raise RuntimeError(f"bad benchmark output: {label}: {output!r}")
    diag_lines = [line for line in errors.splitlines() if line.startswith("DIAG ")]
    stats_lines = [line for line in log_path.read_text().splitlines()
                   if line.startswith("RPC_STATS ")]
    if len(diag_lines) != 1 or len(stats_lines) != 1:
        raise RuntimeError(f"missing counters: {label}: {errors!r}")
    diagnostic = fields(diag_lines[0])
    server_stats = fields(stats_lines[0])
    return [label, rep, *bench_values, process.returncode, queue_peak,
            thread_peak, fd_peak,
            *[diagnostic.get(name, 0) for name in DIAG_FIELDS],
            *[server_stats.get(name, 0) for name in SERVER_FIELDS]]


DIAG_FIELDS = ("connect_fail", "connect_reason_connect",
               "connect_status_deadline",
               "connect_reason_deadline", "connect_reason_receive",
               "connect_p50_us", "connect_p99_us", "connect_max_us",
               "call_fail", "call_reason_deadline", "call_reason_receive",
               "call_p50_us", "call_p99_us", "decode_fail")
SERVER_FIELDS = ("accepted", "rejected_capacity", "rejected_worker_start",
                 "rejected_total", "peak_active", "active_after_stop")


def main():
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    server_binary, bench = map(pathlib.Path, sys.argv[1:3])
    output = pathlib.Path(sys.argv[3])
    output.mkdir(parents=True, exist_ok=True)
    root = pathlib.Path(tempfile.mkdtemp(prefix="rpc-failure-diagnostic-", dir=output))
    print(f"artifacts: {root}", flush=True)
    with (root / "raw.csv").open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["case", "round", "protocol", "mode", "threads",
                         "value_bytes", "ops", "failures", "setup_failures",
                         "wall_ms", "attempted_ops_s", "p50_us", "p95_us",
                         "p99_us", "client_cpu_ms", "client_peak_rss_kb",
                         "process_returncode", "listen_queue_sampled_peak",
                         "server_threads_sampled_peak", "server_fds_sampled_peak",
                         *DIAG_FIELDS, *SERVER_FIELDS])
        for protocol in ("v1", "v2"):
            for mode, threads in (("fresh", 32), ("fresh", 128), ("reuse", 128)):
                for rep in range(1, 4):
                    row = one_case(server_binary, bench, root,
                                   protocol, mode, threads, rep)
                    writer.writerow(row)
                    file.flush()
                    print(f"{row[0]}: failures={row[7]} "
                          f"connect_fail={row[20]} call_fail={row[28]} "
                          f"rejected_capacity={row[-5]} "
                          f"queue_sampled_peak={row[17]}", flush=True)
    print("RESULT: 18/18 diagnostic rows archived", flush=True)


if __name__ == "__main__":
    main()
