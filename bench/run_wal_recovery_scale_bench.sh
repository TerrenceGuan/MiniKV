#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
output=/mnt/d/Work/KV/private/过程文档/阶段01资料/12x_WAL恢复规模与同步原始数据.csv
printf 'filesystem,rep,mode,records,wal_bytes,write_ms,close_ms,recovery_open_ms,write_wal_fsyncs,total_wal_fsyncs,verified_keys\n' > "$output"
for fs_label in v9fs ext; do
  for rep in 1 2 3; do
    for spec in close:100 close:1000 close:5000 sync:1000; do
      mode=${spec%%:*}
      count=${spec##*:}
      if [[ "$fs_label" == v9fs ]]; then
        dbdir="build-wsl/testdata/wal_scale_${mode}_${count}_${rep}"
      else
        dbdir="/tmp/minikv_wal_scale_${mode}_${count}_${rep}"
      fi
      printf '%s,' "$fs_label" >> "$output"
      ./build-wsl/minikv_wal_recovery_scale_bench "$mode" "$count" "$rep" "$dbdir" >> "$output"
    done
  done
done
