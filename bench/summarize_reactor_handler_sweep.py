"""Summarize run_reactor_handler_sweep.py and its per-TID CPU snapshots."""

import csv
import json
import pathlib
import statistics
import sys


root = pathlib.Path(sys.argv[1])
rows = list(csv.DictReader((root / "raw.csv").open(encoding="utf-8")))
for row in rows:
    handlers = int(row["handlers"])
    rep = int(row["round"])
    tids = json.loads((root / f"h{handlers}-r{rep}-tid-cpu.json").read_text())
    ordered = sorted((int(k), v) for k, v in tids.items())
    # RpcServer::Start creates all Handler threads before the Reactor thread.
    row["reactor_cpu_ms"] = ordered[-1][1]
    row["handler_cpu_ms"] = sum(v for _, v in ordered[-handlers-1:-1])

def med(group, field):
    return round(statistics.median(float(row[field]) for row in group), 1)

print("handlers,rounds,ops_s_median,p99_us_median,server_cpu_ms_median,"
      "reactor_cpu_ms_median,handler_cpu_ms_median,peak_queue_max,"
      "threads,ops,failures")
for handlers in (1, 4, 8, 16, 32):
    group = [row for row in rows if int(row["handlers"]) == handlers]
    print(handlers, len(group), med(group, "ops_s"), med(group, "p99_us"),
          med(group, "server_cpu_ms"), med(group, "reactor_cpu_ms"),
          med(group, "handler_cpu_ms"),
          max(int(row["peak_queued_tasks"]) for row in group),
          max(int(row["threads"]) for row in group),
          sum(int(row["ops"]) for row in group),
          sum(int(row["failures"]) for row in group), sep=",")
