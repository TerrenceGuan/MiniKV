"""Run 32-client v1 reuse Ping with 0 or 8 slow Handler clients.

Usage: python3 run_rpc_reactor_mixed.py BENCH OUTPUT_DIR
The three configurations are (slow clients, Handler threads) = (0,4),
(8,4), (8,1). Each runs three 3-second trials in interleaved order.
"""

import csv
import pathlib
import subprocess
import sys


def main():
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    bench = pathlib.Path(sys.argv[1]).resolve()
    root = pathlib.Path(sys.argv[2])
    root.mkdir(parents=True, exist_ok=True)
    configs = ((0, 4), (8, 4), (8, 1))
    with (root / "mixed.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        for round_number in range(1, 4):
            for slow_threads, handlers in configs:
                name = f"slow{slow_threads}-handlers{handlers}-round{round_number}"
                args = [str(bench), "3000", "5", str(slow_threads), str(handlers)]
                result = subprocess.run(args, text=True, capture_output=True,
                                        timeout=30, check=False)
                (root / f"{name}.log").write_text(
                    f"command: {' '.join(args)}\nexit: {result.returncode}\n"
                    f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}",
                    encoding="utf-8")
                lines = result.stdout.strip().splitlines()
                if len(lines) != 2:
                    raise RuntimeError(f"invalid benchmark output: {name}")
                if round_number == 1 and (slow_threads, handlers) == configs[0]:
                    writer.writerow(["round", "slow_threads", "handlers",
                                     *lines[0].split(","), "exit_code"])
                writer.writerow([round_number, slow_threads, handlers,
                                 *lines[1].split(","), result.returncode])
                file.flush()
                print(name, lines[1], f"exit={result.returncode}", flush=True)
                if result.returncode:
                    raise RuntimeError(f"benchmark failed: {name}")


if __name__ == "__main__":
    main()
