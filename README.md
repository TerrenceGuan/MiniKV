# MiniKV

用 C++17 实现的键值存储系统：单机 LSM 引擎，以及基于 Raft 的分布式服务。

本仓库使用 POSIX 文件与网络接口，建议在 Linux 或 WSL2 中构建。
测试入口见 [tests/README.md](tests/README.md)。

## 能力概览

- 单机：WAL、MemTable（SkipList）、非阻塞 Flush、SSTable、Size-Tiered Compaction、CLI 与 Benchmark
- 分布式：Raft（选举、复制、持久化、状态机 Apply、快照、joint consensus 成员变更）、静态分片、TCP RPC、远程客户端、故障演示

测试目录：`tests/engine/`、`tests/rpc/`、`tests/raft/`、`tests/cluster/`。

## 构建

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

## 快速试用

```bash
mkdir -p data/demo data/cluster
./build/minikv_cli ./data/demo put user:1 alice
./build/minikv_cli ./data/demo get user:1

./build/minikv_cluster_cli ./data/cluster topology
./build/minikv_cluster_cli ./data/cluster put user:1 alice
./build/minikv_cluster_cli ./data/cluster get user:1
```

远程服务由服务进程和网络客户端组成：

```bash
./build/minikv_server ./data/server 9090 4 3
./build/minikv_remote_cli 127.0.0.1 9090 put user:1 alice
./build/minikv_remote_cli 127.0.0.1 9090 get user:1
```

三个独立进程组成一个初始为三成员的 Raft group：

```bash
./build/minikv_node 1 ./data/n1 9101 1=127.0.0.1:9101 2=127.0.0.1:9102 3=127.0.0.1:9103
./build/minikv_node 2 ./data/n2 9102 1=127.0.0.1:9101 2=127.0.0.1:9102 3=127.0.0.1:9103
./build/minikv_node 3 ./data/n3 9103 1=127.0.0.1:9101 2=127.0.0.1:9102 3=127.0.0.1:9103
```

`minikv_remote_cli` 连接当前 Leader 的端口。Follower 返回 `not leader`，不会代替 Leader 确认请求。

## 整机串测与 Benchmark

```bash
./build/test_engine_e2e
./build/test_cluster_e2e

./scripts/demo_failover.sh
./build/minikv_bench --ops 5000 --value-bytes 100 --db ./data/bench
./build/minikv_cluster_bench --ops 2000 --shards 4 --db ./data/cluster_bench
```

基准命令用于本机功能与性能观察；记录运行环境、数据规模和同步选项后再比较结果。

可选的 Group Commit V1 默认关闭。嵌入式使用时可设置
`options.enable_group_commit = true`，并按负载调整
`group_commit_max_writers`、`group_commit_max_bytes` 和
`group_commit_wait_us`（默认分别为 8、64 KiB、0 µs）。每次写入仍保留独立 WAL
记录；同组只要有一次写要求同步，就共用一次 WAL 同步。组不是跨写请求事务。
存储错误后的写入结果可能未知，需关闭并重开数据库确认实际恢复状态。

## 查看 WAL

```bash
./build/minikv_wal_dump ./data/demo/000001.log
```

## 嵌入示例

```cpp
#include "minikv/db.h"

minikv::Options options;
options.create_if_missing = true;

minikv::DB* db = nullptr;
minikv::Status s = minikv::DB::Open(options, "./data/demo", &db);
```
