#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <thread>

#include "cluster/kv_rpc.h"
#include "cluster/shard_cluster.h"
#include "rpc/server.h"

namespace {
std::atomic<bool> running{true};
void StopSignal(int) {
  running.store(false);
}
}  // 命名空间

int main(int argc, char** argv) {
  if (argc < 3) {
    std::cerr << "用法: " << argv[0]
              << " <data-dir> <port> [shards] [replicas] [--stats] "
                 "[--handler-threads=N]\n";
    return 1;
  }
  minikv::cluster::ShardClusterOptions options;
  options.root_dir = argv[1];
  options.persist = true;
  options.num_shards = argc > 3 ? static_cast<uint32_t>(std::atoi(argv[3])) : 2;
  options.replicas_per_shard =
      argc > 4 ? static_cast<uint32_t>(std::atoi(argv[4])) : 3;

  minikv::cluster::ShardCluster cluster(options);
  minikv::Status s = cluster.Open();
  if (!s.ok()) {
    std::cerr << s.ToString() << "\n";
    return 1;
  }
  cluster.ElectReplica0Leaders(100);
  minikv::cluster::KvRpcService service(&cluster);
  minikv::rpc::RpcServer server;
  if (argc > 6) {
    const std::string option = argv[6];
    const std::string prefix = "--handler-threads=";
    if (option.rfind(prefix, 0) != 0) {
      std::cerr << "invalid handler thread option\n";
      return 1;
    }
    const size_t count =
        std::strtoull(option.c_str() + prefix.size(), nullptr, 10);
    s = server.SetHandlerPool(count, 128);
    if (!s.ok()) {
      std::cerr << s.ToString() << "\n";
      return 1;
    }
  }
  s = server.SetContextHandler(
      [&](const std::string& req, std::string* resp,
          const minikv::rpc::RpcRequestContext& context) {
        return service.Handle(req, resp, &context);
      });
  if (!s.ok()) {
    std::cerr << s.ToString() << "\n";
    return 1;
  }
  s = server.Start("0.0.0.0", static_cast<uint16_t>(std::atoi(argv[2])));
  if (!s.ok()) {
    std::cerr << s.ToString() << "\n";
    return 1;
  }
  std::signal(SIGINT, StopSignal);
  std::signal(SIGTERM, StopSignal);
  std::cout << "MiniKV 服务已监听端口 " << server.BoundPort() << "\n";
  uint64_t now = 200;
  while (running.load()) {
    cluster.TickAll(now);
    now += 50;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  server.Stop();
  if (argc > 5 && std::string(argv[5]) == "--stats") {
    const auto stats = server.GetStats();
    std::cout << "RPC_STATS accepted=" << stats.accepted_connections
              << " rejected_capacity=" << stats.rejected_capacity
              << " rejected_worker_start=" << stats.rejected_worker_start
              << " rejected_total=" << stats.rejected_connections
              << " peak_active=" << stats.peak_active_connections
              << " rejected_queue=" << stats.rejected_queue
              << " rejected_budget=" << stats.rejected_budget
              << " rejected_response_budget=" << stats.rejected_response_budget
              << " peak_queued_tasks=" << stats.peak_queued_tasks
              << " peak_payload_bytes=" << stats.peak_payload_bytes
              << " peak_reassembly_bytes=" << stats.peak_reassembly_bytes
              << " peak_response_bytes=" << stats.peak_response_bytes
              << " active_after_stop=" << stats.active_connections << "\n";
  }
  cluster.Close();
  return 0;
}
