"""Measure fresh and reusable KV connections at 1/8/32/128 workers.

Usage: python3 run_rpc_connection_matrix.py OLD_SERVER NEW_SERVER BENCH OUTPUT_DIR
       [TARGET_OPS] [DURATION_MS] [SIZES_CSV]
The output directory must remain available until the process finishes.
"""

import csv
import os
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
            raise RuntimeError(f"server exited: {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("server startup timeout")


def metrics(pid):
    try:
        fields = {}
        for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
            if ":" in line:
                key, value = line.split(":", 1)
                fields[key] = value.strip()
        stat = pathlib.Path(f"/proc/{pid}/stat").read_text().split()
        return {
            "rss": int(fields["VmRSS"].split()[0]),
            "hwm": int(fields["VmHWM"].split()[0]),
            "threads": int(fields["Threads"]),
            "fds": len(list(pathlib.Path(f"/proc/{pid}/fd").iterdir())),
            "cpu_ms": 1000 * (int(stat[13]) + int(stat[14])) /
                      os.sysconf("SC_CLK_TCK"),
        }
    except (FileNotFoundError, ProcessLookupError):
        return None


def run_bench(binary, port, version, protocol, mode, threads, size,
              round_number, target_ops, duration_ms, server_pid, root):
    per_thread = max(1, (target_ops + threads - 1) // threads)
    key = f"bench-{size}"
    before = metrics(server_pid)
    args = [str(binary), "127.0.0.1", str(port), protocol, mode,
            str(threads), str(size), str(per_thread), key]
    if duration_ms:
        args.append(str(duration_ms))
    process = subprocess.Popen(
        args,
        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    peak_server_rss = 0
    peak_server_threads = 0
    peak_server_fds = 0
    start = time.monotonic()
    while process.poll() is None:
        sample = metrics(server_pid)
        if sample:
            peak_server_rss = max(peak_server_rss, sample["rss"])
            peak_server_threads = max(peak_server_threads, sample["threads"])
            peak_server_fds = max(peak_server_fds, sample["fds"])
        if time.monotonic() - start > 90:
            process.kill()
            raise RuntimeError(f"benchmark timed out: {version} {protocol} "
                               f"{mode} {threads} {size} round {round_number}")
        time.sleep(0.01)
    stdout, stderr = process.communicate()
    after = metrics(server_pid)
    if after is None:
        raise RuntimeError("server exited during benchmark")
    peak_server_rss = max(peak_server_rss, after["rss"])
    peak_server_threads = max(peak_server_threads, after["threads"])
    peak_server_fds = max(peak_server_fds, after["fds"])
    values = stdout.strip().split(",")
    if len(values) != 14:
        raise RuntimeError(f"bad benchmark row: {stdout!r} {stderr!r}")
    if stderr and process.returncode != 0:
        (root / f"error-{version}-{protocol}-{mode}-{threads}-{size}-"
                f"{round_number}.txt").write_text(stderr, encoding="utf-8")
    return [version, round_number, *values, process.returncode,
            after["cpu_ms"] - before["cpu_ms"], peak_server_rss,
            after["hwm"], peak_server_threads, peak_server_fds, duration_ms]


def main():
    if len(sys.argv) not in (5, 6, 7, 8):
        raise SystemExit(__doc__)
    old_server, new_server, bench = map(pathlib.Path, sys.argv[1:4])
    output = pathlib.Path(sys.argv[4])
    target_ops = int(sys.argv[5]) if len(sys.argv) >= 6 else 1000
    duration_ms = int(sys.argv[6]) if len(sys.argv) >= 7 else 0
    sizes = tuple(map(int, sys.argv[7].split(","))) if len(sys.argv) == 8 \
        else (64, 1024, 65536)
    if target_ops <= 0:
        raise SystemExit("TARGET_OPS must be positive")
    if duration_ms < 0 or not sizes or any(size <= 0 for size in sizes):
        raise SystemExit("invalid duration or sizes")
    output.mkdir(parents=True, exist_ok=True)
    root = pathlib.Path(tempfile.mkdtemp(prefix="rpc-connection-", dir=output))
    print(f"artifacts: {root}", flush=True)
    path = root / "raw.csv"
    header = ["server", "round", "protocol", "mode", "threads", "value_bytes",
              "ops", "failures", "setup_failures", "wall_ms", "ops_s",
              "p50_us", "p95_us", "p99_us", "client_cpu_ms",
              "client_peak_rss_kb", "process_returncode", "server_cpu_ms",
              "server_sampled_peak_rss_kb", "server_lifetime_hwm_kb",
              "server_sampled_peak_threads", "server_sampled_peak_fds",
              "target_duration_ms"]
    rows = 0
    failed_rows = 0
    protocols = os.getenv("MINIKV_BENCH_PROTOCOLS", "v1,v2").split(",")
    modes = os.getenv("MINIKV_BENCH_MODES", "fresh,reuse").split(",")
    thread_counts = tuple(map(int, os.getenv(
        "MINIKV_BENCH_THREADS", "1,8,32,128").split(",")))
    rounds = int(os.getenv("MINIKV_BENCH_ROUNDS", "3"))
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(header)
        for version, server_binary in (("worker_6c36072", old_server),
                                       ("reactor_current", new_server)):
            port = free_port()
            data = root / f"{version}-data"
            data.mkdir()
            with (root / f"{version}-server.log").open("w") as log:
                server = subprocess.Popen(
                    [str(server_binary), str(data), str(port), "1", "1",
                     "--stats"],
                    stdout=log, stderr=subprocess.STDOUT)
                try:
                    wait_ready(port, server)
                    for protocol in protocols:
                        for mode in modes:
                            for threads in thread_counts:
                                for size in sizes:
                                    for rep in range(1, rounds + 1):
                                        row = run_bench(
                                            bench, port, version, protocol,
                                            mode, threads, size, rep,
                                            target_ops, duration_ms,
                                            server.pid, root)
                                        writer.writerow(row)
                                        file.flush()
                                        rows += 1
                                        if int(row[7]) or int(row[8]) or int(row[16]):
                                            failed_rows += 1
                                        print(f"{version} {protocol} {mode} "
                                              f"threads={threads} size={size} "
                                              f"round={rep} ops_s={row[10]} "
                                              f"failures={row[7]} "
                                              f"setup_failures={row[8]}",
                                              flush=True)
                finally:
                    server.send_signal(signal.SIGTERM)
                    try:
                        server.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait(timeout=5)
    print(f"RESULT: rows={rows} failed_rows={failed_rows} csv={path}")


if __name__ == "__main__":
    main()
