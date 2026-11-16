#include "cluster/kv_rpc.h"

#include "raft/rpc_bridge.h"
#include "rpc/client.h"
#include "rpc/codec.h"

namespace minikv {
namespace cluster {
namespace {

int32_t StatusCode(const Status& s) {
  if (s.ok()) {
    return 0;
  }
  if (s.IsNotFound()) {
    return 1;
  }
  return 2;
}

Status DecodeRemoteStatus(int32_t code, const std::string& message) {
  if (code == 0) {
    return Status::OK();
  }
  if (code == 1) {
    return Status::NotFound(message);
  }
  return Status::IOError(message);
}

Status FinishBusiness(Status status, rpc::RpcDeadline deadline,
                      const rpc::RpcClientOptions& options,
                      rpc::RpcCallResult* result) {
  if (options.cancelled != nullptr && options.cancelled->load()) {
    status = Status::IOError("rpc cancelled");
    if (result) {
      *result = {status, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kCancelled};
    }
  } else if (std::chrono::steady_clock::now() >= deadline) {
    status = Status::IOError("rpc deadline exceeded");
    if (result) {
      *result = {status, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kDeadline};
    }
  } else if (result) {
    *result = {status,
               status.IsCorruption() ? rpc::RpcCallOutcome::kUnknown
                                     : rpc::RpcCallOutcome::kCompleted,
               status.IsCorruption() ? rpc::RpcFailureReason::kProtocol
                                     : rpc::RpcFailureReason::kNone};
  }
  return status;
}

}  // 命名空间

Status KvRpcService::Handle(const std::string& request_payload,
                            std::string* response_payload,
                            const rpc::RpcRequestContext* context) {
  if (cluster_ == nullptr || response_payload == nullptr) {
    return Status::InvalidArgument("KV service is not initialized");
  }
  rpc::RpcHeader header;
  std::string body;
  Status s = rpc::DecodePayload(request_payload, &header, &body);
  if (!s.ok()) {
    return s;
  }
  if (context && context->Cancelled()) {
    return Status::IOError("rpc request cancelled");
  }
  rpc::RpcHeader response_header = header;
  std::string response_body;

  if (header.type == rpc::MsgType::kKvPutReq) {
    rpc::KvPutReq req;
    s = rpc::DecodeKvPutReq(body, &req);
    if (!s.ok()) {
      return s;
    }
    if (context && context->Cancelled()) {
      return Status::IOError("rpc request cancelled");
    }
    if (context) {
      context->MarkBusinessStarted();
    }
    Status operation = cluster_->Put(req.key, req.value);
    rpc::KvPutResp resp;
    resp.code = StatusCode(operation);
    resp.message = operation.ok() ? "" : operation.ToString();
    s = rpc::EncodeKvPutResp(resp, &response_body);
    response_header.type = rpc::MsgType::kKvPutResp;
  } else if (header.type == rpc::MsgType::kKvGetReq) {
    rpc::KvGetReq req;
    s = rpc::DecodeKvGetReq(body, &req);
    if (!s.ok()) {
      return s;
    }
    if (context && context->Cancelled()) {
      return Status::IOError("rpc request cancelled");
    }
    rpc::KvGetResp resp;
    if (context) {
      context->MarkBusinessStarted();
    }
    Status operation = cluster_->Get(req.key, &resp.value);
    resp.code = StatusCode(operation);
    resp.message = operation.ok() ? "" : operation.ToString();
    s = rpc::EncodeKvGetResp(resp, &response_body);
    response_header.type = rpc::MsgType::kKvGetResp;
  } else if (header.type == rpc::MsgType::kKvDeleteReq) {
    rpc::KvDeleteReq req;
    s = rpc::DecodeKvDeleteReq(body, &req);
    if (!s.ok()) {
      return s;
    }
    if (context && context->Cancelled()) {
      return Status::IOError("rpc request cancelled");
    }
    if (context) {
      context->MarkBusinessStarted();
    }
    Status operation = cluster_->Delete(req.key);
    rpc::KvDeleteResp resp;
    resp.code = StatusCode(operation);
    resp.message = operation.ok() ? "" : operation.ToString();
    s = rpc::EncodeKvDeleteResp(resp, &response_body);
    response_header.type = rpc::MsgType::kKvDeleteResp;
  } else {
    return Status::InvalidArgument("unsupported KV RPC message");
  }
  if (!s.ok()) {
    return s;
  }
  return rpc::EncodeLogicalPayload(response_header, response_body,
                                   response_payload);
}

Status RaftKvRpcService::Handle(const std::string& request_payload,
                                std::string* response_payload,
                                const rpc::RpcRequestContext* context) {
  if (node_ == nullptr || db_ == nullptr || response_payload == nullptr) {
    return Status::InvalidArgument("Raft KV service is not initialized");
  }
  rpc::RpcHeader header;
  std::string body;
  Status s = rpc::DecodePayload(request_payload, &header, &body);
  if (!s.ok()) {
    return s;
  }
  if (context && context->Cancelled()) {
    return Status::IOError("rpc request cancelled");
  }
  if (header.type == rpc::MsgType::kRaftRequestVoteReq ||
      header.type == rpc::MsgType::kRaftAppendEntriesReq ||
      header.type == rpc::MsgType::kRaftInstallSnapshotReq) {
    return raft::HandleRaftRpcPayload(node_, request_payload, response_payload,
                                      context);
  }

  rpc::RpcHeader response_header = header;
  std::string response_body;
  if (header.type == rpc::MsgType::kKvPutReq) {
    rpc::KvPutReq req;
    s = rpc::DecodeKvPutReq(body, &req);
    if (!s.ok()) {
      return s;
    }
    if (context && context->Cancelled()) {
      return Status::IOError("rpc request cancelled");
    }
    if (context) {
      context->MarkBusinessStarted();
    }
    Status operation =
        node_->Propose(raft::KvCommand::EncodePut(req.key, req.value), nullptr);
    rpc::KvPutResp resp{StatusCode(operation),
                        operation.ok() ? "" : operation.ToString()};
    s = rpc::EncodeKvPutResp(resp, &response_body);
    response_header.type = rpc::MsgType::kKvPutResp;
  } else if (header.type == rpc::MsgType::kKvGetReq) {
    rpc::KvGetReq req;
    s = rpc::DecodeKvGetReq(body, &req);
    if (!s.ok()) {
      return s;
    }
    if (context && context->Cancelled()) {
      return Status::IOError("rpc request cancelled");
    }
    rpc::KvGetResp resp;
    if (context) {
      context->MarkBusinessStarted();
    }
    Status operation = node_->ConfirmLeadership();
    if (operation.ok() && context && context->Cancelled()) {
      operation = Status::IOError("rpc request cancelled");
    }
    if (operation.ok()) {
      operation = db_->Get(ReadOptions(), req.key, &resp.value);
    }
    resp.code = StatusCode(operation);
    resp.message = operation.ok() ? "" : operation.ToString();
    s = rpc::EncodeKvGetResp(resp, &response_body);
    response_header.type = rpc::MsgType::kKvGetResp;
  } else if (header.type == rpc::MsgType::kKvDeleteReq) {
    rpc::KvDeleteReq req;
    s = rpc::DecodeKvDeleteReq(body, &req);
    if (!s.ok()) {
      return s;
    }
    if (context && context->Cancelled()) {
      return Status::IOError("rpc request cancelled");
    }
    if (context) {
      context->MarkBusinessStarted();
    }
    Status operation =
        node_->Propose(raft::KvCommand::EncodeDelete(req.key), nullptr);
    rpc::KvDeleteResp resp{StatusCode(operation),
                           operation.ok() ? "" : operation.ToString()};
    s = rpc::EncodeKvDeleteResp(resp, &response_body);
    response_header.type = rpc::MsgType::kKvDeleteResp;
  } else {
    return Status::InvalidArgument("unsupported node RPC message");
  }
  if (!s.ok()) {
    return s;
  }
  return rpc::EncodeLogicalPayload(response_header, response_body,
                                   response_payload);
}

RemoteClusterClient::RemoteClusterClient(std::string host, uint16_t port,
                                         rpc::RpcClientOptions options)
    : host_(std::move(host)), port_(port), options_(options) {}

Status RemoteClusterClient::Call(rpc::MsgType request_type,
                                 rpc::MsgType response_type,
                                 const std::string& request_body,
                                 std::string* response_body,
                                 rpc::RpcDeadline deadline,
                                 rpc::RpcCallResult* result) {
  rpc::RpcClient client(options_);
  Status s = client.Connect(host_, port_, deadline);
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
  s = rpc::EncodeLogicalPayload(header, request_body, &request_payload);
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
    s = Status::Corruption("unexpected KV RPC response");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kUnknown,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  return Status::OK();
}

Status RemoteClusterClient::Put(const std::string& key,
                                const std::string& value,
                                rpc::RpcCallResult* result) {
  const auto deadline =
      std::chrono::steady_clock::now() + options_.call_timeout;
  rpc::KvPutReq req{key, value};
  std::string body;
  Status s = rpc::EncodeKvPutReq(req, &body);
  if (!s.ok()) {
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  std::string response_body;
  s = Call(rpc::MsgType::kKvPutReq, rpc::MsgType::kKvPutResp, body,
           &response_body, deadline, result);
  if (!s.ok()) {
    return s;
  }
  rpc::KvPutResp resp;
  s = rpc::DecodeKvPutResp(response_body, &resp);
  return FinishBusiness(
      s.ok() ? DecodeRemoteStatus(resp.code, resp.message) : s, deadline,
      options_, result);
}

Status RemoteClusterClient::Get(const std::string& key, std::string* value,
                                rpc::RpcCallResult* result) {
  const auto deadline =
      std::chrono::steady_clock::now() + options_.call_timeout;
  if (value == nullptr) {
    Status s = Status::InvalidArgument("null value output");
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  rpc::KvGetReq req{key};
  std::string body;
  Status s = rpc::EncodeKvGetReq(req, &body);
  if (!s.ok()) {
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  std::string response_body;
  s = Call(rpc::MsgType::kKvGetReq, rpc::MsgType::kKvGetResp, body,
           &response_body, deadline, result);
  if (!s.ok()) {
    return s;
  }
  rpc::KvGetResp resp;
  s = rpc::DecodeKvGetResp(response_body, &resp);
  if (!s.ok()) {
    return FinishBusiness(s, deadline, options_, result);
  }
  s = DecodeRemoteStatus(resp.code, resp.message);
  s = FinishBusiness(s, deadline, options_, result);
  if (s.ok()) {
    *value = std::move(resp.value);
  }
  return s;
}

Status RemoteClusterClient::Delete(const std::string& key,
                                   rpc::RpcCallResult* result) {
  const auto deadline =
      std::chrono::steady_clock::now() + options_.call_timeout;
  rpc::KvDeleteReq req{key};
  std::string body;
  Status s = rpc::EncodeKvDeleteReq(req, &body);
  if (!s.ok()) {
    if (result) {
      *result = {s, rpc::RpcCallOutcome::kNotSent,
                 rpc::RpcFailureReason::kProtocol};
    }
    return s;
  }
  std::string response_body;
  s = Call(rpc::MsgType::kKvDeleteReq, rpc::MsgType::kKvDeleteResp, body,
           &response_body, deadline, result);
  if (!s.ok()) {
    return s;
  }
  rpc::KvDeleteResp resp;
  s = rpc::DecodeKvDeleteResp(response_body, &resp);
  return FinishBusiness(
      s.ok() ? DecodeRemoteStatus(resp.code, resp.message) : s, deadline,
      options_, result);
}

}  // 命名空间 cluster
}  // 命名空间 minikv
