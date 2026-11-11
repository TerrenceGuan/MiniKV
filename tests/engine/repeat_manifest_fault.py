"""Repeat the MANIFEST fault test and keep every failing run's output."""

import pathlib
import subprocess
import sys


def main():
    if len(sys.argv) != 4:
        raise SystemExit("usage: repeat_manifest_fault.py TEST_BINARY RUNS OUTPUT_DIR")
    binary = pathlib.Path(sys.argv[1]).resolve()
    runs = int(sys.argv[2])
    output = pathlib.Path(sys.argv[3])
    output.mkdir(parents=True, exist_ok=True)
    failures = 0
    for index in range(1, runs + 1):
        result = subprocess.run(
            [str(binary)], cwd=binary.parent, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=20,
        )
        if result.returncode != 0:
            failures += 1
            path = output / f"manifest-failure-{index:02d}.txt"
            path.write_text(result.stdout, encoding="utf-8")
            print(f"failure run={index} log={path}")
    print(f"runs={runs} failures={failures}")


if __name__ == "__main__":
    main()
