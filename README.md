# MiniKV

MiniKV 是一个使用 C++17 实现的键值存储项目，包含单机 LSM 存储引擎、Raft 共识、静态分片和 TCP RPC。项目提供嵌入式 API、命令行工具、测试与基准程序，适合学习存储引擎和分布式系统的实现。

## 功能与架构

- **存储引擎**：Put / Get / Delete，WAL 恢复、SkipList MemTable、后台 Flush、SSTable 和 Size-Tiered Compaction。
- **Raft**：选举、日志复制与持久化、状态机应用、快照，以及基于 joint consensus 的成员变更。
- **集群与通信**：静态分片、进程内多副本集群、TCP RPC，以及独立进程运行的 Raft 节点。
- **工具**：单机和集群 CLI、远程客户端、WAL 查看器、故障演示和基准测试。

单机写入先记录 WAL，再更新 MemTable；MemTable 达到阈值后转为 Immutable MemTable，由后台线程写入 SSTable，并按策略合并。分布式模式中，Raft 将提交的操作应用到各副本的存储引擎。

## 环境与构建

项目使用 POSIX 文件和网络接口，建议在 Linux 或 WSL2 中构建。需要 CMake 3.16 或更高版本、支持 C++17 的编译器和线程库；部分测试与基准仅在 Linux 下构建。

在仓库根目录执行：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

`MINIKV_BUILD_TESTS` 和 `MINIKV_BUILD_TOOLS` 均默认开启，可在配置时通过 `-DMINIKV_BUILD_TESTS=OFF` 或 `-DMINIKV_BUILD_TOOLS=OFF` 关闭。关闭工具后，下文的 CLI 和基准程序不会生成。

## 快速开始

以下命令均在仓库根目录执行。每条 CLI 命令会打开并关闭指定数据库；不存在的键显示 `(null)`。

```bash
mkdir -p data
./build/minikv_cli ./data/demo put user:1 alice
./build/minikv_cli ./data/demo get user:1       # alice
./build/minikv_cli ./data/demo delete user:1
./build/minikv_cli ./data/demo get user:1       # (null)
```

### 进程内分片集群

`minikv_cluster_cli` 在当前进程内运行多分片 Raft 副本，默认使用 2 个分片、每个分片 3 个副本，并持久化到指定目录。

```bash
./build/minikv_cluster_cli ./data/cluster topology
./build/minikv_cluster_cli ./data/cluster put user:1 alice
./build/minikv_cluster_cli ./data/cluster which user:1
./build/minikv_cluster_cli ./data/cluster get user:1
```

命令前可指定 `--shards N`、`--replicas R` 或 `--no-persist`；跨命令复用同一目录时应保持分片和副本配置一致。该模式的副本位于同一进程内。

### 远程访问进程内集群

先在一个终端启动服务，参数依次为数据目录、端口、分片数和每个分片的副本数：

```bash
./build/minikv_server ./data/server 9090 4 3
```

在另一个终端执行：

```bash
./build/minikv_remote_cli 127.0.0.1 9090 put user:1 alice
./build/minikv_remote_cli 127.0.0.1 9090 get user:1
./build/minikv_remote_cli 127.0.0.1 9090 delete user:1
```

服务监听 `0.0.0.0`，通过 Ctrl+C 停止。这里的分片和副本仍在同一服务进程中。

### 三进程 Raft

分别在三个终端运行以下命令。每个节点需要独立的数据目录、唯一 ID，以及一致的初始成员列表：

```bash
./build/minikv_node 1 ./data/n1 9101 1=127.0.0.1:9101 2=127.0.0.1:9102 3=127.0.0.1:9103
./build/minikv_node 2 ./data/n2 9102 1=127.0.0.1:9101 2=127.0.0.1:9102 3=127.0.0.1:9103
./build/minikv_node 3 ./data/n3 9103 1=127.0.0.1:9101 2=127.0.0.1:9102 3=127.0.0.1:9103
```

等待选举完成后，使用 `minikv_remote_cli` 连接当前 Leader 的端口，例如 `./build/minikv_remote_cli 127.0.0.1 9101 get user:1`。Leader 由选举决定，不一定是节点 1；Follower 返回 `not leader`，客户端不会自动发现 Leader。这个示例是单个 Raft 组，不提供跨进程多分片路由。各节点可通过 Ctrl+C 停止。

## 嵌入式 API

公开头文件位于 `include/minikv/`，CMake 目标为 `minikv`。下面是完整的打开、写入、读取和关闭示例；实际程序应根据需要处理每一步的错误。

```cpp
#include <iostream>
#include <memory>
#include <string>
#include "minikv/db.h"

int main() {
  minikv::Options options;
  minikv::DB* raw_db = nullptr;
  minikv::Status s = minikv::DB::Open(options, "./data/example", &raw_db);
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    return 1;
  }
  std::unique_ptr<minikv::DB> db(raw_db);
  s = db->Put(minikv::WriteOptions{}, "user:1", "alice");
  std::string value;
  if (s.ok()) s = db->Get(minikv::ReadOptions{}, "user:1", &value);
  if (s.ok()) std::cout << value << '\n';
  else std::cerr << s.ToString() << '\n';
  minikv::Status close_status = db->Close();
  if (!close_status.ok()) std::cerr << close_status.ToString() << '\n';
  return s.ok() && close_status.ok() ? 0 : 1;
}
```

在同一 CMake 工程中可用 `target_link_libraries(your_target PRIVATE minikv)` 链接。`DB::Open` 成功后由调用方管理返回对象，并应在析构前调用 `Close()`。

常用配置见 [`options.h`](include/minikv/options.h)：`write_buffer_size` 默认 4 MiB，`compaction_trigger` 默认 4，`sync` 默认开启；`WriteOptions::sync` 可覆盖单次写入的同步选项。可选的 Group Commit 默认关闭：设置 `enable_group_commit = true` 后，可按负载调整 `group_commit_max_writers`、`group_commit_max_bytes` 和 `group_commit_wait_us`（默认分别为 8、64 KiB、0 µs）。每次写入仍保留独立 WAL 记录，同组有写入要求同步时共用一次 WAL 同步；组提交不是跨请求事务。存储错误后的写入结果可能未知，需关闭并重开数据库确认恢复状态。

## 测试与工具

测试按 `engine/`、`rpc/`、`raft/` 和 `cluster/` 分层，详见 [tests/README.md](tests/README.md)。可单独运行整机串测和故障演示：

```bash
./build/test_engine_e2e
./build/test_cluster_e2e
./scripts/demo_failover.sh
```

运行示例基准：

```bash
./build/minikv_bench --ops 5000 --value-bytes 100 --db ./data/bench
./build/minikv_cluster_bench --ops 2000 --shards 4 --db ./data/cluster_bench
```

基准程序应使用专用数据目录，不要指向已有业务数据：`minikv_bench` 会清理其数据库目录中的引擎文件和 `simple.wal`，集群基准也会清理其 `local` 子目录中的引擎文件。单机基准使用非同步写入，集群基准使用同步持久化及进程内传输，两者的吞吐量不能直接等同比较。比较结果时应记录运行环境、数据规模和同步选项。故障演示脚本运行的是 `test_failover` 测试。

WAL 文件编号可能变化，可选择数据库目录中实际存在的 `.log` 文件查看：

```bash
./build/minikv_wal_dump ./data/demo/000001.log
```

## 目录结构

```text
include/minikv/  公开 API
src/engine/      LSM 存储引擎
src/raft/        Raft 共识、持久化和传输
src/rpc/         RPC 编解码、客户端和服务端
src/cluster/     分片、集群客户端和 KV RPC
tools/           CLI、服务端及 WAL 工具
tests/           各子系统与端到端测试
bench/           基准程序及辅助脚本
scripts/         演示脚本
```
