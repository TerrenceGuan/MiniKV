#include "raft/tcp_transport.h"

#include "rpc/client.h"
#include "rpc/codec.h"

namespace minikv {
namespace raft {

TcpRaftTransport::TcpRaftTransport(std::map<NodeId, Endpoint> endpoints,
                                   rpc::RpcClientOptions options)
    : endpoints_(std::move(endpoints)), options_(options) {}

Status TcpRaftTransport::Call(NodeId to, rpc::MsgType request_type,
                              rpc::MsgType response_type,
                              const std::string& body,
                              std::string* response_body,
                              rpc::RpcDeadline deadline,
                              rpc::RpcCallResult* result) {
  auto it = endpoints_.find(to);
  if (it == endpoints_.end()) {
    Status s = Status::NotFound("Raft peer endpoint");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kConnect};
    }
    return s;
  }
  rpc::RpcClient client(options_);
  Status s = client.Connect(it->second.host, it->second.port, deadline);
  if (!s.ok()) {
    if (result) {
      *result = client.LastResult();
    }
    return s;
  }
  rpc::RpcHeader header;
  header.type = request_type;
  header.request_id = next_request_id_.fetch_add(1);
  std::string request_payload;
  s = rpc::EncodeLogicalPayload(header, body, &request_payload);
  if (!s.ok()) {
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  std::string response_payload;
  s = client.Call(request_payload, &response_payload, deadline);
  if (result) {
    *result = client.LastResult();
  }
  if (!s.ok()) {
    return s;
  }
  rpc::RpcHeader response_header;
  s = rpc::DecodePayload(response_payload, &response_header, response_body);
  if (!s.ok()) {
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  if (response_header.type != response_type ||
      response_header.request_id != header.request_id) {
    s = Status::Corruption("unexpected Raft RPC response");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  return Status::OK();
}

Status TcpRaftTransport::SendRequestVote(NodeId to,
                                         const rpc::RaftRequestVoteReq& req,
                                         rpc::RaftRequestVoteResp* resp) {
  return SendRequestVoteDetailed(to, req, resp, nullptr);
}

Status TcpRaftTransport::SendRequestVoteDetailed(
    NodeId to, const rpc::RaftRequestVoteReq& req,
    rpc::RaftRequestVoteResp* resp, rpc::RpcCallResult* result) {
  const auto deadline =
      std::chrono::steady_clock::now() + options_.call_timeout;
  std::string body;
  Status s = rpc::EncodeRaftRequestVoteReq(req, &body);
  if (!s.ok()) {
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  std::string response_body;
  s = Call(to, rpc::MsgType::kRaftRequestVoteReq,
           rpc::MsgType::kRaftRequestVoteResp, body, &response_body, deadline,
           result);
  if (!s.ok()) {
    return s;
  }
  s = rpc::DecodeRaftRequestVoteResp(response_body, resp);
  if (options_.cancelled && options_.cancelled->load()) {
    s = Status::IOError("rpc cancelled");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kCancelled};
    }
  } else if (std::chrono::steady_clock::now() >= deadline) {
    s = Status::IOError("rpc deadline exceeded");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kDeadline};
    }
  } else if (!s.ok() && result) {
    *result = {s, rpc::RpcCallOutcome::kUnknown,
               rpc::RpcFailureReason::kProtocol};
  }
  return s;
}

Status TcpRaftTransport::SendAppendEntries(NodeId to,
                                           const rpc::RaftAppendEntriesReq& req,
                                           rpc::RaftAppendEntriesResp* resp) {
  return SendAppendEntriesDetailed(to, req, resp, nullptr);
}

Status TcpRaftTransport::SendAppendEntriesDetailed(
    NodeId to, const rpc::RaftAppendEntriesReq& req,
    rpc::RaftAppendEntriesResp* resp, rpc::RpcCallResult* result) {
  const auto deadline =
      std::chrono::steady_clock::now() + options_.call_timeout;
  std::string body;
  Status s = rpc::EncodeRaftAppendEntriesReq(req, &body);
  if (!s.ok()) {
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  std::string response_body;
  s = Call(to, rpc::MsgType::kRaftAppendEntriesReq,
           rpc::MsgType::kRaftAppendEntriesResp, body, &response_body, deadline,
           result);
  if (!s.ok()) {
    return s;
  }
  s = rpc::DecodeRaftAppendEntriesResp(response_body, resp);
  if (options_.cancelled && options_.cancelled->load()) {
    s = Status::IOError("rpc cancelled");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kCancelled};
    }
  } else if (std::chrono::steady_clock::now() >= deadline) {
    s = Status::IOError("rpc deadline exceeded");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kDeadline};
    }
  } else if (!s.ok() && result) {
    *result = {s, rpc::RpcCallOutcome::kUnknown,
               rpc::RpcFailureReason::kProtocol};
  }
  return s;
}

Status TcpRaftTransport::SendInstallSnapshot(
    NodeId to, const rpc::RaftInstallSnapshotReq& req,
    rpc::RaftInstallSnapshotResp* resp) {
  return SendInstallSnapshotDetailed(to, req, resp, nullptr);
}

Status TcpRaftTransport::SendInstallSnapshotDetailed(
    NodeId to, const rpc::RaftInstallSnapshotReq& req,
    rpc::RaftInstallSnapshotResp* resp, rpc::RpcCallResult* result) {
  const auto deadline =
      std::chrono::steady_clock::now() + options_.call_timeout;
  std::string body;
  Status s = rpc::EncodeRaftInstallSnapshotReq(req, &body);
  if (!s.ok()) {
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  std::string response_body;
  s = Call(to, rpc::MsgType::kRaftInstallSnapshotReq,
           rpc::MsgType::kRaftInstallSnapshotResp, body, &response_body,
           deadline, result);
  if (!s.ok()) {
    return s;
  }
  s = rpc::DecodeRaftInstallSnapshotResp(response_body, resp);
  if (options_.cancelled && options_.cancelled->load()) {
    s = Status::IOError("rpc cancelled");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kCancelled};
    }
  } else if (std::chrono::steady_clock::now() >= deadline) {
    s = Status::IOError("rpc deadline exceeded");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kDeadline};
    }
  } else if (!s.ok() && result) {
    *result = {s, rpc::RpcCallOutcome::kUnknown,
               rpc::RpcFailureReason::kProtocol};
  }
  return s;
}

}  // 命名空间 raft
}  // 命名空间 minikv
