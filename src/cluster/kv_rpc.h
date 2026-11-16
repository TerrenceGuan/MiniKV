#pragma once

#include <atomic>
#include <cstdint>
#include <string>

#include "cluster/shard_cluster.h"
#include "minikv/status.h"
#include "raft/node.h"
#include "rpc/client.h"
#include "rpc/server.h"

namespace minikv {
namespace cluster {

// 将集群 API 适配为 RPC 协议定义的 KV 消息。
class KvRpcService {
 public:
  explicit KvRpcService(ShardCluster* cluster) : cluster_(cluster) {}
  Status Handle(const std::string& request_payload,
                std::string* response_payload,
                const rpc::RpcRequestContext* context = nullptr);

 private:
  ShardCluster* cluster_;
};

// 独立部署的 Raft 副本及本地 DB 的 RPC 入口。
// 同一监听端口接收 Raft 节点通信和客户端 KV 请求。
class RaftKvRpcService {
 public:
  RaftKvRpcService(raft::RaftNode* node, DB* db) : node_(node), db_(db) {}
  Status Handle(const std::string& request_payload,
                std::string* response_payload,
                const rpc::RpcRequestContext* context = nullptr);

 private:
  raft::RaftNode* node_;
  DB* db_;
};

// Put/Get/Delete 网络客户端；路由由服务端负责，拓扑变化无需重建客户端。
class RemoteClusterClient {
 public:
  RemoteClusterClient(std::string host, uint16_t port,
                      rpc::RpcClientOptions options = {});

  Status Put(const std::string& key, const std::string& value,
             rpc::RpcCallResult* result = nullptr);
  Status Get(const std::string& key, std::string* value,
             rpc::RpcCallResult* result = nullptr);
  Status Delete(const std::string& key, rpc::RpcCallResult* result = nullptr);

 private:
  Status Call(rpc::MsgType request_type, rpc::MsgType response_type,
              const std::string& request_body, std::string* response_body,
              rpc::RpcDeadline deadline, rpc::RpcCallResult* result);

  std::string host_;
  uint16_t port_;
  rpc::RpcClientOptions options_;
  std::atomic<uint64_t> next_request_id_{1};
};

}  // 命名空间 cluster
}  // 命名空间 minikv
