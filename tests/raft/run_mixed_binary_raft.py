"""Run two real old/new Raft nodes, forcing each version to lead once.

Usage: python3 run_mixed_binary_raft.py OLD_NODE NEW_NODE NEW_CLI DB_CLI OUTPUT_DIR
The two-voter cluster requires the other version's vote and log replication.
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
            raise RuntimeError(f"node exited early: {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("node did not listen")


def run_cli(binary, *args):
    return subprocess.run([str(binary), *map(str, args)], text=True,
                          capture_output=True, timeout=10)


def stop(process):
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            raise RuntimeError("node failed to stop within 15 seconds")


def case(label, leader_binary, follower_binary, remote_cli, db_cli, root):
    directory = root / label
    directory.mkdir()
    ports = [free_port(), free_port()]
    while ports[1] == ports[0]:
        ports[1] = free_port()
    members = [f"1=127.0.0.1:{ports[0]}", f"2=127.0.0.1:{ports[1]}"]
    nodes = []
    logs = []
    events = []
    key, value = "mixed-raft-key", f"{label}-replicated"
    try:
        for index, binary in enumerate((leader_binary, follower_binary)):
            data = directory / f"node-{index + 1}"
            data.mkdir()
            log = (directory / f"node-{index + 1}.log").open("w")
            logs.append(log)
            process = subprocess.Popen(
                [str(binary), str(index + 1), str(data), str(ports[index]),
                 *members], stdout=log, stderr=subprocess.STDOUT)
            nodes.append(process)
            wait_ready(ports[index], process)
            if index == 0:
                # The sole candidate cannot win until the other voter starts.
                time.sleep(0.45)
        until = time.monotonic() + 12
        attempts = 0
        while time.monotonic() < until:
            attempts += 1
            result = run_cli(remote_cli, "127.0.0.1", ports[0],
                             "put", key, value)
            if result.returncode == 0 and result.stdout.strip() == "OK":
                break
            events.append(f"candidate Put attempt {attempts}: "
                          f"rc={result.returncode} "
                          f"out={result.stdout.strip()!r} "
                          f"err={result.stderr.strip()!r}")
            time.sleep(0.1)
        else:
            raise RuntimeError("designated candidate did not become leader")
        events.append(f"candidate Put succeeded after {attempts} attempts")
        result = run_cli(remote_cli, "127.0.0.1", ports[0], "get", key)
        if result.returncode != 0 or result.stdout.strip() != value:
            raise RuntimeError(f"leader Get failed: {result.stdout} {result.stderr}")
        events.append("leader Get returned committed value")
        follower_write = run_cli(remote_cli, "127.0.0.1", ports[1],
                                 "put", "follower-must-reject", "x")
        if follower_write.returncode == 0:
            raise RuntimeError("follower unexpectedly accepted Put")
        events.append(f"follower Put rejected: {follower_write.stderr.strip()}")
        time.sleep(0.5)
    finally:
        for process in reversed(nodes):
            stop(process)
        for log in logs:
            log.close()
        (directory / "events.log").write_text("\n".join(events) + "\n",
                                               encoding="utf-8")
    for index in (1, 2):
        data = directory / f"node-{index}" / "kv"
        result = run_cli(db_cli, data, "get", key)
        if result.returncode != 0 or result.stdout.strip() != value:
            raise RuntimeError(f"node {index} did not persist replicated value: "
                               f"{result.stdout} {result.stderr}")
        events.append(f"node {index} local DB recovered committed value")
    (directory / "events.log").write_text("\n".join(events) + "\n",
                                           encoding="utf-8")
    print(f"{label}: cross-version election, Put/Get, follower rejection, "
          "replication, local recovery passed", flush=True)


def main():
    if len(sys.argv) != 6:
        raise SystemExit(__doc__)
    old_node, new_node, remote_cli, db_cli = map(pathlib.Path, sys.argv[1:5])
    output = pathlib.Path(sys.argv[5])
    output.mkdir(parents=True, exist_ok=True)
    root = pathlib.Path(tempfile.mkdtemp(prefix="mixed-raft-", dir=output))
    print(f"artifacts: {root}", flush=True)
    case("old-leader-new-follower", old_node, new_node, remote_cli, db_cli, root)
    case("new-leader-old-follower", new_node, old_node, remote_cli, db_cli, root)
    print("RESULT: ALL PASSED", flush=True)


if __name__ == "__main__":
    main()
