#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "minikv/status.h"
#include "rpc/message.h"

namespace minikv {
namespace rpc {

// 请求/响应处理：输入为完整 payload（含 header），输出完整 payload。
using RpcHandler = std::function<Status(const std::string& req_payload,
                                        std::string* resp_payload)>;

enum class RpcRequestCompletion {
  kPending,
  kCancelled,
  kBusinessCompleted,
  kHandlerFailed
};

class RpcRequestContext {
 public:
  RpcRequestContext(std::chrono::steady_clock::time_point deadline,
                    std::shared_ptr<const std::string> payload)
      : deadline_(deadline), payload_(std::move(payload)) {}
  bool Cancelled() const {
    return cancelled_.load() || std::chrono::steady_clock::now() >= deadline_;
  }
  bool StopRequested() const {
    return cancelled_.load();
  }
  bool DeadlineExpired() const {
    return std::chrono::steady_clock::now() >= deadline_;
  }
  bool Cancel() {
    return !cancelled_.exchange(true);
  }
  bool MarkTimeoutOnce() {
    return !timeout_counted_.exchange(true);
  }
  bool PublishOnce(RpcRequestCompletion value) {
    auto expected = RpcRequestCompletion::kPending;
    return completion_.compare_exchange_strong(expected, value);
  }
  RpcRequestCompletion Completion() const {
    return completion_.load();
  }
  void MarkResponseSent() {
    response_sent_.store(true);
  }
  bool ResponseSent() const {
    return response_sent_.load();
  }
  void MarkBusinessStarted() const {
    business_started_.store(true);
  }
  bool BusinessStarted() const {
    return business_started_.load();
  }
  const std::string& Payload() const {
    return *payload_;
  }
  size_t PayloadBytes() const {
    return payload_->size();
  }
  std::chrono::steady_clock::time_point Deadline() const {
    return deadline_;
  }

 private:
  const std::chrono::steady_clock::time_point deadline_;
  const std::shared_ptr<const std::string> payload_;
  std::atomic<bool> cancelled_{false};
  std::atomic<RpcRequestCompletion> completion_{RpcRequestCompletion::kPending};
  std::atomic<bool> response_sent_{false};
  std::atomic<bool> timeout_counted_{false};
  mutable std::atomic<bool> business_started_{false};
};

using ContextRpcHandler = std::function<Status(const std::string&, std::string*,
                                               const RpcRequestContext&)>;

struct RpcServerStats {
  size_t active_connections = 0;
  size_t active_workers = 0;
  size_t active_handlers = 0;
  size_t active_contexts = 0;
  size_t completed_unjoined_workers = 0;
  size_t payload_bytes_in_use = 0;
  size_t reassembly_bytes_in_use = 0;
  size_t peak_payload_bytes = 0;
  size_t peak_reassembly_bytes = 0;
  size_t response_bytes_in_use = 0;
  size_t queued_tasks = 0;
  size_t queued_completions = 0;
  size_t peak_queued_tasks = 0;
  size_t peak_response_bytes = 0;
  uint64_t rejected_connections = 0;
  uint64_t rejected_capacity = 0;
  uint64_t rejected_worker_start = 0;
  uint64_t accepted_connections = 0;
  size_t peak_active_connections = 0;
  uint64_t rejected_budget = 0;
  uint64_t rejected_queue = 0;
  uint64_t rejected_response_budget = 0;
  uint64_t cancelled_requests = 0;
  uint64_t timed_out_requests = 0;
  uint64_t completed_requests = 0;
  uint64_t failed_requests = 0;
  uint64_t responses_sent = 0;  // 服务端本地发送成功，不代表客户端已收到。
};

class RpcServer {
 public:
  RpcServer();
  ~RpcServer();

  RpcServer(const RpcServer&) = delete;
  RpcServer& operator=(const RpcServer&) = delete;

  Status SetHandler(RpcHandler handler);
  Status SetContextHandler(ContextRpcHandler handler);
  Status SetMaxConnections(size_t limit);
  Status SetPayloadBudget(size_t bytes);
  Status SetRequestTimeout(std::chrono::milliseconds timeout);
  Status SetTimeouts(std::chrono::milliseconds idle,
                     std::chrono::milliseconds frame);
  Status SetHandlerPool(size_t threads, size_t queue_capacity);
  Status SetIoBudget(size_t bytes);
  Status SetResponseBudget(size_t bytes);
  size_t ActiveConnections() const;
  RpcServerStats GetStats() const;

  // host 例如 "127.0.0.1"；port=0 表示由内核分配临时端口。
  Status Start(const std::string& host, uint16_t port);
  void Stop();

  uint16_t BoundPort() const {
    return bound_port_;
  }
  bool Running() const {
    return running_.load();
  }

 private:
  struct Connection;
  struct Task;
  struct Completion;
  void ReactorLoop();
  void HandlerLoop();
  void AcceptReady();
  void ReadReady(uint64_t id);
  void WriteReady(uint64_t id);
  void ProcessFrame(uint64_t id);
  void DrainCompletions();
  void ScanDeadlines();
  void CloseConnection(uint64_t id, bool timed_out = false);
  bool UpdateInterest(Connection& connection);
  bool QueueFrame(Connection& connection, const std::string& payload,
                  bool business);
  bool PrepareNextResponseFrame(Connection& connection);
  void ReleaseContext(uint64_t id);
  void WakeReactor();

  RpcHandler handler_;
  ContextRpcHandler context_handler_;
  std::atomic<bool> running_{false};
  int listen_fd_ = -1;
  uint16_t bound_port_ = 0;
  int epoll_fd_ = -1;
  int wake_fd_ = -1;
  std::thread reactor_thread_;
  std::vector<std::thread> handler_threads_;
  mutable std::mutex mu_;
  mutable std::mutex lifecycle_mu_;
  std::condition_variable task_cv_;
  std::set<int> client_fds_;
  std::map<uint64_t, std::unique_ptr<Connection>> connections_;
  std::map<uint64_t, std::shared_ptr<RpcRequestContext>> contexts_;
  std::deque<Task> tasks_;
  std::deque<Completion> completions_;
  uint64_t next_connection_id_ = 2;
  RpcServerStats counters_;
  size_t max_connections_ = 128;
  size_t payload_budget_ = 256 * 1024 * 1024;
  size_t response_budget_ = 256 * 1024 * 1024;
  size_t handler_count_ = 4;
  size_t task_capacity_ = 128;
  size_t io_budget_ = 256 * 1024;
  std::chrono::milliseconds idle_timeout_{30000};
  std::chrono::milliseconds frame_timeout_{5000};
  std::chrono::milliseconds request_timeout_{30000};
};

}  // 命名空间 rpc
}  // 命名空间 minikv
