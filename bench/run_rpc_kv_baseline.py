"""Run comparable Remote KV Get samples against old and new Release servers.

Usage: python3 run_rpc_kv_baseline.py OLD_SERVER NEW_SERVER BENCH OUTPUT_DIR [OPS]
Each run retains its data directory, server logs, and raw CSV.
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


def ready(port, process):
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
    stat = pathlib.Path(f"/proc/{pid}/stat").read_text().split()
    ticks = int(stat[13]) + int(stat[14])
    cpu_ms = 1000.0 * ticks / os.sysconf("SC_CLK_TCK")
    status = pathlib.Path(f"/proc/{pid}/status").read_text().splitlines()
    fields = {line.split(":", 1)[0]: line.split(":", 1)[1].strip()
              for line in status if ":" in line}
    rss_kb = int(fields.get("VmRSS", "0 kB").split()[0])
    threads = int(fields["Threads"])
    fds = len(list(pathlib.Path(f"/proc/{pid}/fd").iterdir()))
    return cpu_ms, rss_kb, threads, fds


def main():
    if len(sys.argv) not in (5, 6):
        raise SystemExit(__doc__)
    old_server, new_server, bench = map(pathlib.Path, sys.argv[1:4])
    output = pathlib.Path(sys.argv[4])
    ops_per_round = int(sys.argv[5]) if len(sys.argv) == 6 else 3000
    output.mkdir(parents=True, exist_ok=True)
    root = pathlib.Path(tempfile.mkdtemp(prefix="rpc-baseline-", dir=output))
    csv_path = root / "raw.csv"
    print(f"artifacts: {root}", flush=True)
    header = ["server", "protocol", "value_bytes", "round", "ops", "failures",
              "wall_ms", "ops_s", "bytes_s", "p50_us", "p95_us", "p99_us",
              "client_cpu_ms", "client_peak_rss_kb", "server_cpu_ms",
              "server_rss_kb", "server_threads", "server_fds"]
    with csv_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(header)
        for version, binary in (("old_14ee9b3", old_server),
                                ("new_current", new_server)):
            port = free_port()
            data_dir = root / (version + "-data")
            data_dir.mkdir()
            with (root / (version + "-server.log")).open("w") as log:
                server = subprocess.Popen(
                    [str(binary), str(data_dir), str(port), "1", "1"],
                    stdout=log, stderr=subprocess.STDOUT)
                try:
                    ready(port, server)
                    for protocol in ("v1", "v2"):
                        for value_bytes in (64, 1024, 65536):
                            for rep in range(1, 4):
                                before = metrics(server.pid)
                                result = subprocess.run(
                                    [str(bench), "127.0.0.1", str(port), protocol,
                                     str(value_bytes), str(ops_per_round),
                                     f"bench-{version}-{protocol}-{value_bytes}-{rep}"],
                                    text=True, capture_output=True, timeout=30)
                                if result.returncode != 0:
                                    raise RuntimeError(result.stderr + result.stdout)
                                after = metrics(server.pid)
                                fields = result.stdout.strip().split(",")
                                if len(fields) != 11:
                                    raise RuntimeError(f"bad benchmark row: {fields}")
                                mode, size, ops, failures, wall, throughput, p50, p95, p99, cpu, rss = fields
                                writer.writerow([
                                    version, mode, size, rep, ops, failures, wall,
                                    throughput, 1000 * int(ops) * int(size) / float(wall),
                                    p50, p95, p99, cpu, rss,
                                    after[0] - before[0], after[1], after[2], after[3],
                                ])
                                file.flush()
                                print(f"{version} {protocol} {value_bytes}B round={rep} "
                                      f"ops_s={throughput} failures={failures}", flush=True)
                finally:
                    server.send_signal(signal.SIGTERM)
                    try:
                        server.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait(timeout=5)
    print(f"RESULT: 36/36 samples saved to {csv_path}")


if __name__ == "__main__":
    main()
