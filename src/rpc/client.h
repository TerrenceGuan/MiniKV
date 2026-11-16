#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>

#include "minikv/status.h"
#include "rpc/message.h"

namespace minikv {
namespace rpc {

enum class RpcCallOutcome {
  kNotSent,
  kUnknown,
  kCompleted,
};

enum class RpcFailureReason {
  kNone,
  kDeadline,
  kCancelled,
  kConnect,
  kSend,
  kReceive,
  kProtocol,
};

struct RpcCallResult {
  Status status;
  RpcCallOutcome outcome = RpcCallOutcome::kNotSent;
  RpcFailureReason reason = RpcFailureReason::kNone;
};

using RpcDeadline = std::chrono::steady_clock::time_point;

struct RpcClientOptions {
  std::chrono::milliseconds connect_timeout{1000};
  std::chrono::milliseconds call_timeout{5000};
  unsigned connect_attempts = 2;
  std::chrono::milliseconds retry_delay{50};
  std::atomic<bool>* cancelled = nullptr;
  bool enable_v2 = false;
};

class RpcClient {
 public:
  explicit RpcClient(RpcClientOptions options = {});
  ~RpcClient();

  RpcClient(const RpcClient&) = delete;
  RpcClient& operator=(const RpcClient&) = delete;

  Status Connect(const std::string& host, uint16_t port);
  Status Connect(const std::string& host, uint16_t port, RpcDeadline deadline);
  void Close();

  // 发送一帧请求并读回一帧响应（同步调用）。
  Status Call(const std::string& req_payload, std::string* resp_payload);
  Status Call(const std::string& req_payload, std::string* resp_payload,
              RpcDeadline deadline);
  RpcCallOutcome LastOutcome() const {
    return last_outcome_;
  }
  RpcCallResult LastResult() const {
    return last_result_;
  }
  bool NegotiatedV2() const {
    return negotiated_v2_;
  }

  // 便捷：Ping/Pong
  Status CallPing(const std::string& nonce, std::string* echoed,
                  uint64_t request_id = 1);

 private:
  Status Negotiate(RpcDeadline deadline, bool* legacy, bool* closed_on_probe);
  Status ProbeLegacyKV(const std::string& host, uint16_t port,
                       RpcDeadline deadline);
  int fd_ = -1;
  bool negotiated_v2_ = false;
  bool peer_closed_during_read_ = false;
  RpcClientOptions options_;
  RpcCallOutcome last_outcome_ = RpcCallOutcome::kNotSent;
  RpcCallResult last_result_;
};

// 从已连接 socket 读写一整帧。
Status WriteFrame(int fd, const std::string& payload);
Status ReadFrame(int fd, std::string* payload);

}  // 命名空间 rpc
}  // 命名空间 minikv
