#pragma once

#include <string>
#include <vector>

#include "cluster/shard_router.h"
#include "minikv/status.h"
#include "raft/types.h"

namespace minikv {
namespace cluster {

struct ReplicaInfo {
  raft::NodeId id = 0;
  raft::Role role = raft::Role::kFollower;
};

struct ShardInfo {
  ShardId shard_id = 0;
  raft::NodeId leader_id = 0;  // 0 = 未知
  std::vector<ReplicaInfo> replicas;
};

// 集群只读拓扑（排障 / CLI topology）。
using ClusterTopology = std::vector<ShardInfo>;

}  // 命名空间 cluster
}  // 命名空间 minikv
