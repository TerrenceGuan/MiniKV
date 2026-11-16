"""Measure v1/reuse/32 clients/64 B with isolated server runs.

Usage: python3 run_reactor_handler_sweep.py SERVER BENCH OUTPUT [DURATION_MS]
The server uses 1 shard, 1 replica, backlog 64, capacity 128 and queue 128.
"""

import csv
import json
import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import time


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def ready(port, process):
    until = time.monotonic() + 20
    while time.monotonic() < until:
        if process.poll() is not None:
            raise RuntimeError(f"server exited {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), .2):
                return
        except OSError:
            time.sleep(.02)
    raise RuntimeError("server startup timeout")


def cpu_ticks(pid):
    result = {}
    for task in pathlib.Path(f"/proc/{pid}/task").iterdir():
        try:
            stat = (task / "stat").read_text().split()
            result[task.name] = int(stat[13]) + int(stat[14])
        except FileNotFoundError:
            pass
    return result


def thread_count(pid):
    return len(list(pathlib.Path(f"/proc/{pid}/task").iterdir()))


def run_one(server_binary, bench_binary, root, handlers, rep, duration_ms):
    name = f"h{handlers}-r{rep}"
    data = root / f"{name}-data"
    data.mkdir()
    port = free_port()
    server_log = root / f"{name}-server.log"
    bench_log = root / f"{name}-bench.log"
    with server_log.open("w") as log:
        server = subprocess.Popen(
            [str(server_binary), str(data), str(port), "1", "1", "--stats",
             f"--handler-threads={handlers}"], stdout=log,
            stderr=subprocess.STDOUT)
        try:
            ready(port, server)
            before = cpu_ticks(server.pid)
            peak_threads = thread_count(server.pid)
            args = [str(bench_binary), "127.0.0.1", str(port), "v1", "reuse",
                    "32", "64", "4", "reactor-sweep", str(duration_ms)]
            bench = subprocess.Popen(args, text=True, stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE)
            until = time.monotonic() + max(30, duration_ms / 1000 + 20)
            while bench.poll() is None:
                peak_threads = max(peak_threads, thread_count(server.pid))
                if time.monotonic() > until:
                    bench.kill()
                    raise RuntimeError(f"benchmark timeout {name}")
                time.sleep(.01)
            out, err = bench.communicate()
            bench_log.write_text(out + "\n" + err, encoding="utf-8")
            after = cpu_ticks(server.pid)
        finally:
            server.send_signal(signal.SIGTERM)
            server.wait(timeout=20)
    stats_text = server_log.read_text(encoding="utf-8")
    stats_lines = [line for line in stats_text.splitlines()
                   if line.startswith("RPC_STATS ")]
    if len(stats_lines) != 1:
        raise RuntimeError(f"missing stats {name}: {stats_text}")
    stats = dict((key, int(value)) for key, value in
                 re.findall(r"([a-z_]+)=(\d+)", stats_lines[0]))
    values = out.strip().split(",")
    if len(values) != 14:
        raise RuntimeError(f"bad benchmark output {name}: {out!r} {err!r}")
    tick_ms = 1000 / os.sysconf("SC_CLK_TCK")
    cpu_by_tid = {tid: round((ticks - before.get(tid, ticks)) * tick_ms, 1)
                  for tid, ticks in after.items()}
    (root / f"{name}-tid-cpu.json").write_text(
        json.dumps(cpu_by_tid, indent=2), encoding="utf-8")
    return {
        "handlers": handlers, "round": rep, "duration_ms": duration_ms,
        "ops": int(values[4]), "failures": int(values[5]),
        "setup_failures": int(values[6]), "wall_ms": float(values[7]),
        "ops_s": float(values[8]), "p50_us": float(values[9]),
        "p99_us": float(values[11]), "bench_returncode": bench.returncode,
        "server_cpu_ms": round(sum(cpu_by_tid.values()), 1),
        "max_tid_cpu_ms": max(cpu_by_tid.values()),
        "threads": peak_threads,
        "peak_queued_tasks": stats["peak_queued_tasks"],
        "rejected_queue": stats["rejected_queue"],
        "rejected_capacity": stats["rejected_capacity"],
        "server_log": str(server_log), "bench_log": str(bench_log),
    }


def main():
    if len(sys.argv) not in (4, 5):
        raise SystemExit(__doc__)
    server, bench, root = map(pathlib.Path, sys.argv[1:4])
    duration_ms = int(sys.argv[4]) if len(sys.argv) == 5 else 3000
    root.mkdir(parents=True, exist_ok=True)
    orders = ((1, 4, 8, 16, 32), (32, 16, 8, 4, 1),
              (4, 8, 16, 32, 1))
    with (root / "raw.csv").open("w", newline="", encoding="utf-8") as file:
        writer = None
        for rep, order in enumerate(orders, 1):
            for handlers in order:
                row = run_one(server, bench, root, handlers, rep, duration_ms)
                if writer is None:
                    writer = csv.DictWriter(file, fieldnames=list(row))
                    writer.writeheader()
                writer.writerow(row)
                file.flush()
                print(row, flush=True)


if __name__ == "__main__":
    main()
