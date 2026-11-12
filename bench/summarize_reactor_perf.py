"""Print per-group medians from run_rpc_connection_matrix.py raw CSVs."""

import collections
import csv
import statistics
import sys


def median(rows, key):
    return round(statistics.median(float(row[key]) for row in rows), 1)


groups = collections.defaultdict(list)
for path in sys.argv[1:]:
    with open(path, newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            key = (row["server"], row["protocol"], row["mode"],
                   int(row["threads"]), int(row["value_bytes"]))
            groups[key].append(row)

print("server protocol mode threads bytes rounds ops failures setup_failures "
      "median_ops_s median_p50_us median_p99_us max_threads max_fds "
      "median_server_cpu_ms max_sampled_rss_kb lifetime_hwm_kb")
for key, rows in sorted(groups.items()):
    print(*key, len(rows), sum(int(r["ops"]) for r in rows),
          sum(int(r["failures"]) for r in rows),
          sum(int(r["setup_failures"]) for r in rows),
          median(rows, "ops_s"), median(rows, "p50_us"),
          median(rows, "p99_us"),
          max(int(r["server_sampled_peak_threads"]) for r in rows),
          max(int(r["server_sampled_peak_fds"]) for r in rows),
          median(rows, "server_cpu_ms"),
          max(int(r["server_sampled_peak_rss_kb"]) for r in rows),
          max(int(r["server_lifetime_hwm_kb"]) for r in rows))
