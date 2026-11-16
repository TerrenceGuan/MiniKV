#pragma once

#include <atomic>
#include <map>
#include <string>

#include "raft/transport.h"
#include "rpc/client.h"

namespace minikv {
namespace raft {

struct Endpoint {
  std::string host;
  uint16_t port = 0;
};

// 同步 TCP 传输；端点映射包含初始或后续联合共识配置中可能参与的全部节点。
class TcpRaftTransport : public RaftTransport {
 public:
  explicit TcpRaftTransport(std::map<NodeId, Endpoint> endpoints,
                            rpc::RpcClientOptions options = {});

  Status SendRequestVote(NodeId to, const rpc::RaftRequestVoteReq& req,
                         rpc::RaftRequestVoteResp* resp) override;
  Status SendAppendEntries(NodeId to, const rpc::RaftAppendEntriesReq& req,
                           rpc::RaftAppendEntriesResp* resp) override;
  Status SendInstallSnapshot(NodeId to, const rpc::RaftInstallSnapshotReq& req,
                             rpc::RaftInstallSnapshotResp* resp) override;
  Status SendRequestVoteDetailed(NodeId to, const rpc::RaftRequestVoteReq& req,
                                 rpc::RaftRequestVoteResp* resp,
                                 rpc::RpcCallResult* result);
  Status SendAppendEntriesDetailed(NodeId to,
                                   const rpc::RaftAppendEntriesReq& req,
                                   rpc::RaftAppendEntriesResp* resp,
                                   rpc::RpcCallResult* result);
  Status SendInstallSnapshotDetailed(NodeId to,
                                     const rpc::RaftInstallSnapshotReq& req,
                                     rpc::RaftInstallSnapshotResp* resp,
                                     rpc::RpcCallResult* result);

 private:
  Status Call(NodeId to, rpc::MsgType request_type, rpc::MsgType response_type,
              const std::string& body, std::string* response_body,
              rpc::RpcDeadline deadline, rpc::RpcCallResult* result);

  std::map<NodeId, Endpoint> endpoints_;
  rpc::RpcClientOptions options_;
  std::atomic<uint64_t> next_request_id_{1};
};

}  // 命名空间 raft
}  // 命名空间 minikv
