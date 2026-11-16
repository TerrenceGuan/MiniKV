#include "rpc/server.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <exception>
#include <system_error>
#include <utility>

#include "engine/coding.h"
#include "minikv/slice.h"
#include "rpc/codec.h"

namespace minikv {
namespace rpc {
namespace {
using Clock = std::chrono::steady_clock;
constexpr int kScanMilliseconds = 20;
constexpr int kMaxEvents = 64;

Status ValidateRequest(MsgType type, const std::string& body) {
  switch (type) {
    case MsgType::kPing: {
      Slice remaining(body), nonce;
      return GetLengthPrefixedSlice(&remaining, &nonce) && remaining.empty()
                 ? Status::OK()
                 : Status::Corruption("invalid Ping");
    }
    case MsgType::kKvPutReq: {
      KvPutReq v;
      return DecodeKvPutReq(body, &v);
    }
    case MsgType::kKvGetReq: {
      KvGetReq v;
      return DecodeKvGetReq(body, &v);
    }
    case MsgType::kKvDeleteReq: {
      KvDeleteReq v;
      return DecodeKvDeleteReq(body, &v);
    }
    case MsgType::kRaftRequestVoteReq: {
      RaftRequestVoteReq v;
      return DecodeRaftRequestVoteReq(body, &v);
    }
    case MsgType::kRaftAppendEntriesReq: {
      RaftAppendEntriesReq v;
      return DecodeRaftAppendEntriesReq(body, &v);
    }
    case MsgType::kRaftInstallSnapshotReq: {
      RaftInstallSnapshotReq v;
      return DecodeRaftInstallSnapshotReq(body, &v);
    }
    case MsgType::kHello:
      return body == std::string(1, '\x02')
                 ? Status::OK()
                 : Status::Corruption("invalid Hello");
    default:
      return Status::Corruption("unexpected request type");
  }
}
}  // 命名空间

struct RpcServer::Connection {
  enum class Phase { kReceiving, kHandling, kResponding };
  int fd;
  uint64_t id;
  Phase phase = Phase::kReceiving;
  bool probed_v2 = false;
  bool negotiated_v2 = false;
  bool business_seen = false;
  bool response_is_business = false;
  char length_bytes[4]{};
  size_t length_have = 0;
  std::string frame;
  size_t frame_have = 0;
  size_t frame_reserved = 0;
  size_t discard_remaining = 0;
  Clock::time_point idle_deadline;
  Clock::time_point frame_deadline = Clock::time_point::max();
  Clock::time_point request_deadline = Clock::time_point::max();
  uint64_t fragment_request_id = 0;
  uint32_t fragment_count = 0;
  uint32_t fragment_next = 0;
  uint32_t fragment_total = 0;
  size_t reassembly_reserved = 0;
  std::string logical;
  std::shared_ptr<RpcRequestContext> context;
  std::string response;
  size_t response_reserved = 0;
  std::string send_frame;
  size_t send_frame_reserved = 0;
  size_t send_off = 0;
  uint32_t response_fragment_next = 0;
  uint32_t response_fragment_count = 0;
};

struct RpcServer::Task {
  uint64_t id;
  std::shared_ptr<RpcRequestContext> context;
};

struct RpcServer::Completion {
  uint64_t id;
  Status status;
  std::string response;
  size_t response_reserved = 0;
};

RpcServer::RpcServer() = default;
RpcServer::~RpcServer() {
  Stop();
}

Status RpcServer::SetHandler(RpcHandler handler) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  handler_ = std::move(handler);
  context_handler_ = nullptr;
  return Status::OK();
}

Status RpcServer::SetContextHandler(ContextRpcHandler handler) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  context_handler_ = std::move(handler);
  handler_ = nullptr;
  return Status::OK();
}

Status RpcServer::SetMaxConnections(size_t limit) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  if (!limit) {
    return Status::InvalidArgument("zero connection limit");
  }
  max_connections_ = limit;
  return Status::OK();
}

Status RpcServer::SetPayloadBudget(size_t bytes) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  if (bytes < kRpcMaxPayload) {
    return Status::InvalidArgument("payload budget too small");
  }
  payload_budget_ = bytes;
  return Status::OK();
}

Status RpcServer::SetRequestTimeout(std::chrono::milliseconds timeout) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  if (timeout.count() <= 0) {
    return Status::InvalidArgument("invalid request timeout");
  }
  request_timeout_ = timeout;
  return Status::OK();
}

Status RpcServer::SetTimeouts(std::chrono::milliseconds idle,
                              std::chrono::milliseconds frame) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  if (idle.count() <= 0 || frame.count() <= 0) {
    return Status::InvalidArgument("rpc timeouts must be positive");
  }
  idle_timeout_ = idle;
  frame_timeout_ = frame;
  return Status::OK();
}

Status RpcServer::SetHandlerPool(size_t threads, size_t queue_capacity) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  if (!threads || !queue_capacity) {
    return Status::InvalidArgument("empty handler pool");
  }
  handler_count_ = threads;
  task_capacity_ = queue_capacity;
  return Status::OK();
}

Status RpcServer::SetIoBudget(size_t bytes) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  if (bytes < 4) {
    return Status::InvalidArgument("I/O budget too small");
  }
  io_budget_ = bytes;
  return Status::OK();
}

Status RpcServer::SetResponseBudget(size_t bytes) {
  std::lock_guard<std::mutex> lock(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server running");
  }
  if (!bytes) {
    return Status::InvalidArgument("response budget too small");
  }
  response_budget_ = bytes;
  return Status::OK();
}

size_t RpcServer::ActiveConnections() const {
  std::lock_guard<std::mutex> lock(mu_);
  return client_fds_.size();
}

RpcServerStats RpcServer::GetStats() const {
  std::lock_guard<std::mutex> lock(mu_);
  RpcServerStats result = counters_;
  result.active_connections = client_fds_.size();
  result.active_contexts = contexts_.size();
  result.queued_tasks = tasks_.size();
  result.queued_completions = completions_.size();
  return result;
}

Status RpcServer::Start(const std::string& host, uint16_t port) {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (running_) {
    return Status::InvalidArgument("server already running");
  }
  if (!handler_ && !context_handler_) {
    return Status::InvalidArgument("handler not set");
  }

  const int fd =
      ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    return Status::IOError(std::string("socket: ") + std::strerror(errno));
  }
  int yes = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(port);
  if (::inet_pton(AF_INET, host.c_str(), &address.sin_addr) != 1) {
    ::close(fd);
    return Status::InvalidArgument("bad host address");
  }
  if (::bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0 ||
      ::listen(fd, 64) < 0) {
    const std::string error = std::strerror(errno);
    ::close(fd);
    return Status::IOError("bind/listen: " + error);
  }
  const int epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
  const int wake_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (epoll_fd < 0 || wake_fd < 0) {
    if (epoll_fd >= 0) {
      ::close(epoll_fd);
    }
    if (wake_fd >= 0) {
      ::close(wake_fd);
    }
    ::close(fd);
    return Status::IOError("epoll/eventfd creation failed");
  }
  epoll_event listen_event{};
  listen_event.events = EPOLLIN;
  listen_event.data.u64 = 0;
  epoll_event wake_event{};
  wake_event.events = EPOLLIN;
  wake_event.data.u64 = 1;
  if (::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &listen_event) < 0 ||
      ::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, wake_fd, &wake_event) < 0) {
    ::close(wake_fd);
    ::close(epoll_fd);
    ::close(fd);
    return Status::IOError("epoll registration failed");
  }
  sockaddr_in bound{};
  socklen_t length = sizeof(bound);
  bound_port_ =
      ::getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &length) == 0
          ? ntohs(bound.sin_port)
          : port;
  listen_fd_ = fd;
  epoll_fd_ = epoll_fd;
  wake_fd_ = wake_fd;
  running_ = true;
  try {
    handler_threads_.reserve(handler_count_);
    for (size_t i = 0; i < handler_count_; ++i) {
      handler_threads_.emplace_back(&RpcServer::HandlerLoop, this);
      std::lock_guard<std::mutex> lock(mu_);
      ++counters_.active_workers;
    }
    reactor_thread_ = std::thread(&RpcServer::ReactorLoop, this);
  } catch (const std::exception& error) {
    running_ = false;
    task_cv_.notify_all();
    for (auto& thread : handler_threads_) {
      if (thread.joinable()) {
        thread.join();
      }
    }
    handler_threads_.clear();
    {
      std::lock_guard<std::mutex> lock(mu_);
      counters_.active_workers = 0;
      counters_.completed_unjoined_workers = 0;
    }
    ::close(wake_fd_);
    wake_fd_ = -1;
    ::close(epoll_fd_);
    epoll_fd_ = -1;
    ::close(listen_fd_);
    listen_fd_ = -1;
    return Status::IOError(std::string("server thread: ") + error.what());
  }
  return Status::OK();
}

void RpcServer::WakeReactor() {
  if (wake_fd_ < 0) {
    return;
  }
  const uint64_t one = 1;
  const ssize_t written = ::write(wake_fd_, &one, sizeof(one));
  (void)written;
}

void RpcServer::Stop() {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (listen_fd_ < 0 && !reactor_thread_.joinable() &&
      handler_threads_.empty()) {
    return;
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    running_ = false;
    for (auto& entry : contexts_) {
      entry.second->Cancel();
    }
  }
  task_cv_.notify_all();
  WakeReactor();
  if (reactor_thread_.joinable()) {
    reactor_thread_.join();
  }
  for (auto& thread : handler_threads_) {
    if (thread.joinable()) {
      thread.join();
      std::lock_guard<std::mutex> lock(mu_);
      --counters_.completed_unjoined_workers;
    }
  }
  handler_threads_.clear();
  {
    std::lock_guard<std::mutex> lock(mu_);
    tasks_.clear();
    completions_.clear();
    contexts_.clear();
    counters_.payload_bytes_in_use = 0;
    counters_.reassembly_bytes_in_use = 0;
    counters_.response_bytes_in_use = 0;
  }
  if (listen_fd_ >= 0) {
    ::close(listen_fd_);
    listen_fd_ = -1;
  }
  if (wake_fd_ >= 0) {
    ::close(wake_fd_);
    wake_fd_ = -1;
  }
  if (epoll_fd_ >= 0) {
    ::close(epoll_fd_);
    epoll_fd_ = -1;
  }
}

bool RpcServer::UpdateInterest(Connection& c) {
  epoll_event event{};
  event.data.u64 = c.id;
  if (c.phase == Connection::Phase::kReceiving) {
    event.events = EPOLLIN;
  }
  if (c.phase == Connection::Phase::kResponding) {
    event.events = EPOLLOUT;
  }
  return ::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, c.fd, &event) == 0;
}

void RpcServer::AcceptReady() {
  // LT 模式下，待接纳队列仍有连接时监听 fd 会继续就绪。
  for (int accepted = 0; accepted < kMaxEvents && running_; ++accepted) {
    sockaddr_in peer{};
    socklen_t length = sizeof(peer);
    const int fd = ::accept4(listen_fd_, reinterpret_cast<sockaddr*>(&peer),
                             &length, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (fd < 0) {
      if (errno == EINTR) {
        continue;
      }
      break;
    }
    const uint64_t id = next_connection_id_++;
    auto c = std::make_unique<Connection>();
    c->fd = fd;
    c->id = id;
    c->idle_deadline = Clock::now() + idle_timeout_;
    epoll_event event{};
    event.events = EPOLLIN;
    event.data.u64 = id;
    {
      std::lock_guard<std::mutex> lock(mu_);
      // 接纳连接与 Stop 修改 running_ 共用这把锁。
      if (!running_) {
        ::close(fd);
        break;
      }
      if (client_fds_.size() >= max_connections_) {
        ++counters_.rejected_connections;
        ++counters_.rejected_capacity;
        ::close(fd);
        continue;
      }
      if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &event) != 0) {
        ++counters_.rejected_connections;
        ++counters_.rejected_worker_start;
        ::close(fd);
        continue;
      }
      connections_.emplace(id, std::move(c));
      client_fds_.insert(fd);
      ++counters_.accepted_connections;
      counters_.peak_active_connections =
          std::max(counters_.peak_active_connections, client_fds_.size());
    }
  }
}

void RpcServer::ReleaseContext(uint64_t id) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = contexts_.find(id);
  if (it == contexts_.end()) {
    return;
  }
  counters_.payload_bytes_in_use -= it->second->PayloadBytes();
  contexts_.erase(it);
}

void RpcServer::CloseConnection(uint64_t id, bool timed_out) {
  auto it = connections_.find(id);
  if (it == connections_.end()) {
    return;
  }
  Connection& c = *it->second;
  if (c.context) {
    c.context->Cancel();
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (timed_out) {
      if (!c.context || c.context->MarkTimeoutOnce()) {
        ++counters_.timed_out_requests;
      }
    }
    counters_.payload_bytes_in_use -= c.frame_reserved;
    counters_.reassembly_bytes_in_use -= c.reassembly_reserved;
    counters_.response_bytes_in_use -=
        c.response_reserved + c.send_frame_reserved;
    client_fds_.erase(c.fd);
  }
  if (c.phase != Connection::Phase::kHandling) {
    ReleaseContext(id);
  }
  ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, c.fd, nullptr);
  ::close(c.fd);
  connections_.erase(it);
}

bool RpcServer::PrepareNextResponseFrame(Connection& c) {
  if (c.response_fragment_count == 0) {
    c.response_fragment_count =
        c.response.size() <= kRpcMaxPayload
            ? 1
            : static_cast<uint32_t>((c.response.size() + kRpcFragmentData - 1) /
                                    kRpcFragmentData);
  }
  if (c.response_fragment_next >= c.response_fragment_count) {
    return false;
  }
  std::string payload;
  Status s;
  if (c.response.size() <= kRpcMaxPayload) {
    payload = c.response;
  } else {
    if (!c.negotiated_v2 || c.response.size() > kRpcMaxLogicalPayload) {
      return false;
    }
    s = EncodeFragment(c.response, 1, c.response_fragment_next, &payload);
    if (!s.ok()) {
      return false;
    }
  }
  s = EncodeFrame(payload, &c.send_frame);
  if (!s.ok()) {
    return false;
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (c.send_frame.size() >
        response_budget_ - counters_.response_bytes_in_use) {
      ++counters_.rejected_response_budget;
      return false;
    }
    c.send_frame_reserved = c.send_frame.size();
    counters_.response_bytes_in_use += c.send_frame_reserved;
    counters_.peak_response_bytes = std::max(counters_.peak_response_bytes,
                                             counters_.response_bytes_in_use);
  }
  ++c.response_fragment_next;
  c.send_off = 0;
  c.frame_deadline =
      std::min(Clock::now() + frame_timeout_, c.request_deadline);
  return true;
}

bool RpcServer::QueueFrame(Connection& c, const std::string& payload,
                           bool business) {
  if (!business) {
    std::lock_guard<std::mutex> lock(mu_);
    if (payload.size() > response_budget_ - counters_.response_bytes_in_use) {
      ++counters_.rejected_response_budget;
      return false;
    }
    counters_.response_bytes_in_use += payload.size();
    counters_.peak_response_bytes = std::max(counters_.peak_response_bytes,
                                             counters_.response_bytes_in_use);
    c.response_reserved = payload.size();
    c.response = payload;
  }
  c.response_is_business = business;
  c.response_fragment_next = 0;
  c.response_fragment_count = 0;
  c.phase = Connection::Phase::kResponding;
  return PrepareNextResponseFrame(c) && UpdateInterest(c);
}

void RpcServer::ReadReady(uint64_t id) {
  auto found = connections_.find(id);
  if (found == connections_.end()) {
    return;
  }
  Connection& c = *found->second;
  size_t budget = io_budget_;
  while (budget && c.phase == Connection::Phase::kReceiving && running_) {
    if (c.request_deadline != Clock::time_point::max() &&
        Clock::now() >= std::min(c.request_deadline, c.frame_deadline)) {
      CloseConnection(id, true);
      return;
    }
    if (c.discard_remaining) {
      char discard[16384];
      const size_t want =
          std::min({budget, c.discard_remaining, sizeof(discard)});
      const ssize_t n = ::recv(c.fd, discard, want, 0);
      if (n > 0) {
        budget -= static_cast<size_t>(n);
        c.discard_remaining -= static_cast<size_t>(n);
        if (!c.discard_remaining) {
          CloseConnection(id);
          return;
        }
        continue;
      }
      if (n < 0 && errno == EINTR) {
        continue;
      }
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        break;
      }
      CloseConnection(id);
      return;
    }
    if (c.length_have < 4) {
      const size_t want = std::min(budget, 4 - c.length_have);
      ssize_t n = ::recv(c.fd, c.length_bytes + c.length_have, want, 0);
      if (n > 0) {
        const auto now = Clock::now();
        if (c.length_have == 0) {
          if (c.request_deadline == Clock::time_point::max()) {
            c.request_deadline = now + request_timeout_;
          }
          c.frame_deadline = std::min(now + frame_timeout_, c.request_deadline);
        }
        c.length_have += static_cast<size_t>(n);
        budget -= static_cast<size_t>(n);
        if (c.length_have < 4) {
          continue;
        }
        const uint32_t length = DecodeFixed32(c.length_bytes);
        if (length < kRpcHeaderSize || length > kRpcMaxPayload) {
          CloseConnection(id);
          return;
        }
        bool rejected = false;
        {
          std::lock_guard<std::mutex> lock(mu_);
          const size_t used = counters_.payload_bytes_in_use +
                              counters_.reassembly_bytes_in_use;
          if (used > payload_budget_ || length > payload_budget_ - used) {
            ++counters_.rejected_budget;
            rejected = true;
          } else {
            counters_.payload_bytes_in_use += length;
            counters_.peak_payload_bytes = std::max(
                counters_.peak_payload_bytes, counters_.payload_bytes_in_use);
          }
        }
        if (rejected) {
          c.discard_remaining = length;
          continue;
        }
        c.frame_reserved = length;
        c.frame.resize(length);
        c.frame_have = 0;
        continue;
      }
      if (n < 0 && errno == EINTR) {
        continue;
      }
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        break;
      }
      CloseConnection(id);
      return;
    }
    const size_t want = std::min(budget, c.frame.size() - c.frame_have);
    ssize_t n = ::recv(c.fd, &c.frame[c.frame_have], want, 0);
    if (n > 0) {
      c.frame_have += static_cast<size_t>(n);
      budget -= static_cast<size_t>(n);
      if (c.frame_have == c.frame.size()) {
        ProcessFrame(id);
        if (connections_.find(id) == connections_.end()) {
          return;
        }
      }
      continue;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      break;
    }
    CloseConnection(id);
    return;
  }
}

void RpcServer::ProcessFrame(uint64_t id) {
  Connection& c = *connections_.at(id);
  std::string req = std::move(c.frame);
  {
    std::lock_guard<std::mutex> lock(mu_);
    counters_.payload_bytes_in_use -= c.frame_reserved;
  }
  c.frame_reserved = 0;
  c.frame.clear();
  c.frame_have = 0;
  c.length_have = 0;
  if (Clock::now() >= c.request_deadline) {
    CloseConnection(id, true);
    return;
  }
  RpcHeader header;
  std::string body;
  Status s = DecodePayload(req.substr(0, kRpcHeaderSize), &header, &body);
  if (!s.ok()) {
    CloseConnection(id);
    return;
  }
  const bool fragmented = header.type == MsgType::kFragment;
  if (header.type == MsgType::kFragment) {
    if (!c.negotiated_v2) {
      CloseConnection(id);
      return;
    }
    Fragment part;
    s = DecodeFragment(req, &part);
    if (!s.ok() || part.direction != 0) {
      CloseConnection(id);
      return;
    }
    if (c.fragment_count == 0) {
      if (part.index != 0) {
        CloseConnection(id);
        return;
      }
      bool rejected = false;
      {
        std::lock_guard<std::mutex> lock(mu_);
        const size_t used =
            counters_.payload_bytes_in_use + counters_.reassembly_bytes_in_use;
        if (used > payload_budget_ || part.total > payload_budget_ - used) {
          ++counters_.rejected_budget;
          rejected = true;
        } else {
          counters_.reassembly_bytes_in_use += part.total;
          counters_.peak_reassembly_bytes =
              std::max(counters_.peak_reassembly_bytes,
                       counters_.reassembly_bytes_in_use);
        }
      }
      if (rejected) {
        CloseConnection(id);
        return;
      }
      c.reassembly_reserved = part.total;
      c.fragment_request_id = part.request_id;
      c.fragment_count = part.count;
      c.fragment_total = part.total;
      c.logical.reserve(part.total);
    }
    if (part.index != c.fragment_next || part.count != c.fragment_count ||
        part.total != c.fragment_total ||
        part.request_id != c.fragment_request_id) {
      CloseConnection(id);
      return;
    }
    c.logical.append(part.data);
    ++c.fragment_next;
    if (c.fragment_next != c.fragment_count) {
      return;
    }
    if (c.logical.size() != c.fragment_total) {
      CloseConnection(id);
      return;
    }
    req = std::move(c.logical);
    c.logical.clear();
    {
      std::lock_guard<std::mutex> lock(mu_);
      counters_.reassembly_bytes_in_use -= c.reassembly_reserved;
    }
    c.reassembly_reserved = 0;
    c.fragment_count = 0;
    c.fragment_next = 0;
  } else if (c.fragment_count != 0) {
    CloseConnection(id);
    return;
  }
  s = DecodePayload(req, &header, &body);
  if (!s.ok() || !ValidateRequest(header.type, body).ok() ||
      (fragmented && header.request_id != c.fragment_request_id)) {
    CloseConnection(id);
    return;
  }
  if (header.type == MsgType::kPing) {
    Ping ping;
    if (body.size() <= 64 && DecodePing(body, &ping).ok() &&
        ping.nonce == "MiniKV/v2/hello-probe") {
      if (fragmented || c.business_seen) {
        CloseConnection(id);
        return;
      }
      RpcHeader reply = header;
      reply.type = MsgType::kPong;
      std::string reply_body, reply_payload;
      s = EncodePong(Pong{"MiniKV/v2/available"}, &reply_body);
      if (s.ok()) {
        s = EncodePayload(reply, reply_body, &reply_payload);
      }
      c.probed_v2 = true;
      if (!s.ok() || !QueueFrame(c, reply_payload, false)) {
        CloseConnection(id);
      }
      return;
    }
  }
  if (header.type == MsgType::kHello) {
    if (fragmented || !c.probed_v2 || c.negotiated_v2 || c.business_seen) {
      CloseConnection(id);
      return;
    }
    RpcHeader reply = header;
    reply.type = MsgType::kHelloAck;
    std::string reply_payload;
    s = EncodePayload(reply, std::string(1, '\x02'), &reply_payload);
    c.negotiated_v2 = true;
    if (!s.ok() || !QueueFrame(c, reply_payload, false)) {
      CloseConnection(id);
    }
    return;
  }
  if (Clock::now() >= c.request_deadline) {
    CloseConnection(id, true);
    return;
  }
  auto payload = std::make_shared<const std::string>(std::move(req));
  auto context =
      std::make_shared<RpcRequestContext>(c.request_deadline, payload);
  bool rejected = false;
  {
    std::lock_guard<std::mutex> lock(mu_);
    const size_t used =
        counters_.payload_bytes_in_use + counters_.reassembly_bytes_in_use;
    if (!running_ || used > payload_budget_ ||
        payload->size() > payload_budget_ - used) {
      ++counters_.rejected_budget;
      rejected = true;
    } else if (tasks_.size() >= task_capacity_ ||
               contexts_.size() >= task_capacity_ + handler_count_) {
      ++counters_.rejected_queue;
      rejected = true;
    } else {
      counters_.payload_bytes_in_use += payload->size();
      counters_.peak_payload_bytes = std::max(counters_.peak_payload_bytes,
                                              counters_.payload_bytes_in_use);
      contexts_.emplace(id, context);
      tasks_.push_back(Task{id, context});
      counters_.peak_queued_tasks =
          std::max(counters_.peak_queued_tasks, tasks_.size());
    }
  }
  if (rejected) {
    CloseConnection(id);
    return;
  }
  c.context = std::move(context);
  c.business_seen = true;
  c.phase = Connection::Phase::kHandling;
  if (!UpdateInterest(c)) {
    CloseConnection(id);
    return;
  }
  task_cv_.notify_one();
}

void RpcServer::HandlerLoop() {
  while (true) {
    Task task;
    bool counted = false;
    {
      std::unique_lock<std::mutex> lock(mu_);
      task_cv_.wait(lock, [&] { return !running_ || !tasks_.empty(); });
      if (tasks_.empty()) {
        break;
      }
      task = std::move(tasks_.front());
      tasks_.pop_front();
      if (!task.context->Cancelled() && running_) {
        ++counters_.active_handlers;
        counted = true;
      }
    }
    Status status;
    std::string response;
    if (task.context->Cancelled() || !running_) {
      status = Status::IOError("request cancelled before dispatch");
    } else {
      try {
        if (context_handler_) {
          status = context_handler_(task.context->Payload(), &response,
                                    *task.context);
        } else {
          task.context->MarkBusinessStarted();
          status = handler_(task.context->Payload(), &response);
        }
      } catch (const std::exception& error) {
        status =
            Status::IOError(std::string("handler exception: ") + error.what());
      } catch (...) {
        status = Status::IOError("handler exception");
      }
    }
    if (status.ok() && response.size() > kRpcMaxLogicalPayload) {
      status = Status::InvalidArgument("response too large");
    }
    Completion completion{task.id, status, {}, 0};
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (counted) {
        --counters_.active_handlers;
      }
      const bool expired = task.context->DeadlineExpired();
      const bool cancelled = task.context->StopRequested();
      RpcRequestCompletion result = RpcRequestCompletion::kHandlerFailed;
      if (status.ok()) {
        result = RpcRequestCompletion::kBusinessCompleted;
      } else if ((expired || cancelled) && !task.context->BusinessStarted()) {
        result = RpcRequestCompletion::kCancelled;
      }
      if (task.context->PublishOnce(result)) {
        if (result == RpcRequestCompletion::kBusinessCompleted) {
          ++counters_.completed_requests;
        } else if (result == RpcRequestCompletion::kCancelled) {
          ++counters_.cancelled_requests;
        } else {
          ++counters_.failed_requests;
        }
      }
      if (expired && task.context->MarkTimeoutOnce()) {
        ++counters_.timed_out_requests;
      }
      if (status.ok() && running_ && !task.context->Cancelled()) {
        if (response.size() >
            response_budget_ - counters_.response_bytes_in_use) {
          ++counters_.rejected_response_budget;
          completion.status = Status::IOError("response budget exceeded");
        } else {
          counters_.response_bytes_in_use += response.size();
          counters_.peak_response_bytes = std::max(
              counters_.peak_response_bytes, counters_.response_bytes_in_use);
          completion.response_reserved = response.size();
          completion.response = std::move(response);
        }
      }
      // 每个接纳的任务预留一个完成槽，直到 Reactor
      // 消费；队列长度不超过在途上限。
      completions_.push_back(std::move(completion));
    }
    WakeReactor();
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    --counters_.active_workers;
    ++counters_.completed_unjoined_workers;
  }
}

void RpcServer::DrainCompletions() {
  while (true) {
    Completion completion;
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (completions_.empty()) {
        break;
      }
      completion = std::move(completions_.front());
      completions_.pop_front();
    }
    const uint64_t id = completion.id;
    auto it = connections_.find(id);
    if (it == connections_.end() ||
        it->second->phase != Connection::Phase::kHandling) {
      {
        std::lock_guard<std::mutex> lock(mu_);
        counters_.response_bytes_in_use -= completion.response_reserved;
      }
      ReleaseContext(id);
      continue;
    }
    Connection& c = *it->second;
    if (!running_ || !completion.status.ok() || c.context->Cancelled()) {
      {
        std::lock_guard<std::mutex> lock(mu_);
        counters_.response_bytes_in_use -= completion.response_reserved;
      }
      CloseConnection(id, c.context->DeadlineExpired());
      continue;
    }
    c.response = std::move(completion.response);
    c.response_reserved = completion.response_reserved;
    if (!QueueFrame(c, c.response, true)) {
      CloseConnection(id);
    }
  }
}

void RpcServer::WriteReady(uint64_t id) {
  auto it = connections_.find(id);
  if (it == connections_.end()) {
    return;
  }
  Connection& c = *it->second;
  size_t budget = io_budget_;
  while (budget && c.phase == Connection::Phase::kResponding && running_) {
    if (Clock::now() >= std::min(c.frame_deadline, c.request_deadline)) {
      CloseConnection(id, true);
      return;
    }
    const size_t want = std::min(budget, c.send_frame.size() - c.send_off);
    ssize_t n =
        ::send(c.fd, c.send_frame.data() + c.send_off, want, MSG_NOSIGNAL);
    if (n > 0) {
      c.send_off += static_cast<size_t>(n);
      budget -= static_cast<size_t>(n);
      if (c.send_off != c.send_frame.size()) {
        continue;
      }
      {
        std::lock_guard<std::mutex> lock(mu_);
        counters_.response_bytes_in_use -= c.send_frame_reserved;
      }
      c.send_frame_reserved = 0;
      c.send_frame.clear();
      c.send_off = 0;
      if (c.response_fragment_next < c.response_fragment_count) {
        if (!PrepareNextResponseFrame(c)) {
          CloseConnection(id);
          return;
        }
        continue;
      }
      const bool business = c.response_is_business;
      if (Clock::now() >= c.request_deadline) {
        CloseConnection(id, true);
        return;
      }
      if (business) {
        c.context->MarkResponseSent();
        std::lock_guard<std::mutex> lock(mu_);
        ++counters_.responses_sent;
      }
      {
        std::lock_guard<std::mutex> lock(mu_);
        counters_.response_bytes_in_use -= c.response_reserved;
      }
      c.response_reserved = 0;
      c.response.clear();
      c.response_fragment_count = 0;
      c.response_fragment_next = 0;
      c.response_is_business = false;
      if (business) {
        ReleaseContext(id);
      }
      c.context.reset();
      // 探测、Hello 和首个业务请求属于同次协商调用。
      // 服务端看不到客户端截止时间，但自身请求预算在这些控制帧间也不重置。
      if (business) {
        c.request_deadline = Clock::time_point::max();
      }
      c.frame_deadline = Clock::time_point::max();
      c.idle_deadline = Clock::now() + idle_timeout_;
      c.phase = Connection::Phase::kReceiving;
      if (!UpdateInterest(c)) {
        CloseConnection(id);
        return;
      }
      return;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      break;
    }
    CloseConnection(id);
    return;
  }
}

void RpcServer::ScanDeadlines() {
  const auto now = Clock::now();
  std::vector<uint64_t> expired;
  for (const auto& entry : connections_) {
    const Connection& c = *entry.second;
    bool timeout = false;
    if (c.phase == Connection::Phase::kReceiving) {
      timeout = c.length_have == 0 && c.fragment_count == 0
                    ? now >= std::min(c.idle_deadline, c.request_deadline)
                    : now >= std::min(c.frame_deadline, c.request_deadline);
    } else if (c.phase == Connection::Phase::kResponding) {
      timeout = now >= std::min(c.frame_deadline, c.request_deadline);
    } else {
      timeout = now >= c.request_deadline;
    }
    if (timeout) {
      expired.push_back(entry.first);
    }
  }
  for (uint64_t id : expired) {
    CloseConnection(id, true);
  }
}

void RpcServer::ReactorLoop() {
  std::array<epoll_event, kMaxEvents> events{};
  while (running_) {
    const int count =
        ::epoll_wait(epoll_fd_, events.data(), kMaxEvents, kScanMilliseconds);
    if (count < 0 && errno == EINTR) {
      continue;
    }
    if (count < 0) {
      break;
    }
    bool listener_ready = false;
    for (int i = 0; i < count && running_; ++i) {
      const uint64_t id = events[i].data.u64;
      if (id == 0) {
        listener_ready = true;
        continue;
      }
      if (id == 1) {
        uint64_t pending;
        while (::read(wake_fd_, &pending, sizeof(pending)) > 0) {
        }
        continue;
      }
      auto it = connections_.find(id);
      if (it == connections_.end()) {
        continue;
      }
      const uint32_t flags = events[i].events;
      if (flags & (EPOLLERR | EPOLLHUP)) {
        CloseConnection(id);
        continue;
      }
      if (flags & EPOLLIN) {
        ReadReady(id);
      }
      if (flags & EPOLLOUT) {
        WriteReady(id);
      }
    }
    DrainCompletions();
    ScanDeadlines();
    if (listener_ready && running_) {
      AcceptReady();
    }
  }
  while (!connections_.empty()) {
    CloseConnection(connections_.begin()->first);
  }
}

}  // 命名空间 rpc
}  // 命名空间 minikv
