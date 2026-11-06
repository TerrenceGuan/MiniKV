#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../build-wsl"
printf 'rep,mode,threads,ops_per_thread,wait_us,completed,elapsed_ms,cpu_ms,ops_s,p50_us,p95_us,p99_us,wal_fsyncs,wal_bytes,writers_per_fsync,groups,max_group_writers,deadline_seals,close_ms,recovery_ms\n'
for rep in 1 2 3; do
  printf '%s,' "$rep"; ./minikv_group_commit_bench single 1 150 0
  printf '%s,' "$rep"; ./minikv_group_commit_bench group 1 150 200
  printf '%s,' "$rep"; ./minikv_group_commit_bench single 8 150 0
  printf '%s,' "$rep"; ./minikv_group_commit_bench group 8 150 0
  printf '%s,' "$rep"; ./minikv_group_commit_bench group 8 150 200
done
