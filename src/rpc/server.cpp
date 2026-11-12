#include "rpc/server.h"

#include "rpc/client.h"
#include "rpc/codec.h"
#include "engine/coding.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <algorithm>
#include <chrono>
#include <cstring>
#include <exception>
#include <system_error>
#include <vector>

namespace minikv {
namespace rpc {

namespace {
using Clock = std::chrono::steady_clock;

Status WaitFor(int fd, short events, Clock::time_point deadline) {
  while (true) {
    auto now = Clock::now();
    if (now >= deadline) return Status::IOError("server rpc deadline exceeded");
    auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
    int ms = static_cast<int>(remaining.count());
    if (ms == 0) ms = 1;
    pollfd pfd{fd, events, 0};
    int ready = ::poll(&pfd, 1, ms);
    if (ready > 0) return Status::OK();
    if (ready == 0 || errno == EINTR) continue;
    return Status::IOError(std::string("poll: ") + std::strerror(errno));
  }
}

Status ReadExact(int fd, char* out, size_t size, Clock::time_point deadline) {
  size_t off = 0;
  while (off < size) {
    Status s = WaitFor(fd, POLLIN, deadline);
    if (!s.ok()) return s;
    ssize_t n = ::recv(fd, out + off, size - off, MSG_DONTWAIT);
    if (n > 0) { off += static_cast<size_t>(n); continue; }
    if (n == 0) return Status::IOError("peer closed");
    if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
    return Status::IOError(std::string("recv: ") + std::strerror(errno));
  }
  return Status::OK();
}

Status ReadServerFrame(int fd, std::string* payload,
                       std::chrono::milliseconds idle,
                       std::chrono::milliseconds frame,
                       Clock::time_point absolute = Clock::time_point::max()) {
  char length_bytes[4];
  Status s = ReadExact(fd, length_bytes, 1, std::min(Clock::now() + idle, absolute));
  if (!s.ok()) return s;
  const auto deadline = std::min(Clock::now() + frame, absolute);
  s = ReadExact(fd, length_bytes + 1, 3, deadline);
  if (!s.ok()) return s;
  uint32_t length = DecodeFixed32(length_bytes);
  if (length < kRpcHeaderSize || length > kRpcMaxPayload)
    return Status::Corruption("invalid frame length");
  payload->assign(length, '\0');
  return ReadExact(fd, &(*payload)[0], length, deadline);
}

Status WriteServerFrame(int fd, const std::string& payload,
                        std::chrono::milliseconds frame,
                        Clock::time_point request_deadline) {
  std::string encoded;
  Status s = EncodeFrame(payload, &encoded);
  if (!s.ok()) return s;
  const auto deadline = std::min(Clock::now() + frame, request_deadline);
  size_t off = 0;
  while (off < encoded.size()) {
    s = WaitFor(fd, POLLOUT, deadline);
    if (!s.ok()) return s;
    ssize_t n = ::send(fd, encoded.data() + off, encoded.size() - off,
                       MSG_NOSIGNAL | MSG_DONTWAIT);
    if (n > 0) { off += static_cast<size_t>(n); continue; }
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) continue;
    return Status::IOError(std::string("send: ") + std::strerror(errno));
  }
  return Status::OK();
}

Status WriteServerMessage(int fd, const std::string& payload,
                          bool negotiated_v2, std::chrono::milliseconds frame,
                          Clock::time_point deadline) {
  if (payload.size() <= kRpcMaxPayload)
    return WriteServerFrame(fd, payload, frame, deadline);
  if (!negotiated_v2 || payload.size() > kRpcMaxLogicalPayload)
    return Status::InvalidArgument("large response requires v2");
  const uint32_t count = static_cast<uint32_t>(
      (payload.size() + kRpcFragmentData - 1) / kRpcFragmentData);
  for (uint32_t index = 0; index < count; ++index) {
    std::string fragment;
    Status s = EncodeFragment(payload, 1, index, &fragment);
    if (s.ok()) s = WriteServerFrame(fd, fragment, frame, deadline);
    if (!s.ok()) return s;
  }
  return Status::OK();
}

Status ValidateRequest(MsgType type, const std::string& body) {
  switch (type) {
    case MsgType::kPing: { Ping value; return DecodePing(body, &value); }
    case MsgType::kKvPutReq: { KvPutReq value; return DecodeKvPutReq(body, &value); }
    case MsgType::kKvGetReq: { KvGetReq value; return DecodeKvGetReq(body, &value); }
    case MsgType::kKvDeleteReq: { KvDeleteReq value; return DecodeKvDeleteReq(body, &value); }
    case MsgType::kRaftRequestVoteReq: { RaftRequestVoteReq value; return DecodeRaftRequestVoteReq(body, &value); }
    case MsgType::kRaftAppendEntriesReq: { RaftAppendEntriesReq value; return DecodeRaftAppendEntriesReq(body, &value); }
    case MsgType::kRaftInstallSnapshotReq: { RaftInstallSnapshotReq value; return DecodeRaftInstallSnapshotReq(body, &value); }
    case MsgType::kHello: return body == std::string(1, '\x02')
        ? Status::OK() : Status::Corruption("invalid Hello");
    default: return Status::Corruption("unexpected request type");
  }
}
}  // namespace

RpcServer::RpcServer() = default;

RpcServer::~RpcServer() { Stop(); }

Status RpcServer::SetHandler(RpcHandler handler) {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (running_.load()) return Status::InvalidArgument("server running");
  handler_ = std::move(handler);
  context_handler_ = nullptr;
  return Status::OK();
}

Status RpcServer::SetContextHandler(ContextRpcHandler handler) {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (running_.load()) return Status::InvalidArgument("server running");
  context_handler_ = std::move(handler);
  handler_ = nullptr;
  return Status::OK();
}

Status RpcServer::SetMaxConnections(size_t limit) {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (running_.load()) return Status::InvalidArgument("server running");
  if (limit == 0) return Status::InvalidArgument("zero connection limit");
  max_connections_ = limit;
  return Status::OK();
}

Status RpcServer::SetPayloadBudget(size_t bytes) {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (running_.load()) return Status::InvalidArgument("server running");
  if (bytes < kRpcMaxPayload) return Status::InvalidArgument("payload budget too small");
  payload_budget_ = bytes;
  return Status::OK();
}

Status RpcServer::SetRequestTimeout(std::chrono::milliseconds timeout) {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (running_.load()) return Status::InvalidArgument("server running");
  if (timeout.count() <= 0) return Status::InvalidArgument("invalid request timeout");
  request_timeout_ = timeout;
  return Status::OK();
}

Status RpcServer::SetTimeouts(std::chrono::milliseconds idle,
                              std::chrono::milliseconds frame) {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (running_.load()) return Status::InvalidArgument("server running");
  if (idle.count() <= 0 || frame.count() <= 0)
    return Status::InvalidArgument("rpc timeouts must be positive");
  idle_timeout_ = idle;
  frame_timeout_ = frame;
  return Status::OK();
}

size_t RpcServer::ActiveConnections() const {
  std::lock_guard<std::mutex> lock(mu_);
  return client_fds_.size();
}

RpcServerStats RpcServer::GetStats() const {
  std::lock_guard<std::mutex> lock(mu_);
  RpcServerStats stats = counters_;
  stats.active_connections = client_fds_.size();
  stats.active_contexts = contexts_.size();
  return stats;
}

Status RpcServer::Start(const std::string& host, uint16_t port) {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  if (running_.load()) {
    return Status::InvalidArgument("server already running");
  }
  if (!handler_ && !context_handler_) {
    return Status::InvalidArgument("handler not set");
  }

  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return Status::IOError(std::string("socket: ") + std::strerror(errno));
  }

  int yes = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

  sockaddr_in addr {};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
    ::close(fd);
    return Status::InvalidArgument("bad host address");
  }
  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    const std::string err = std::strerror(errno);
    ::close(fd);
    return Status::IOError("bind: " + err);
  }
  if (::listen(fd, 64) < 0) {
    const std::string err = std::strerror(errno);
    ::close(fd);
    return Status::IOError("listen: " + err);
  }

  sockaddr_in bound {};
  socklen_t blen = sizeof(bound);
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &blen) == 0) {
    bound_port_ = ntohs(bound.sin_port);
  } else {
    bound_port_ = port;
  }

  listen_fd_ = fd;
  running_.store(true);
  try {
    accept_thread_ = std::thread(&RpcServer::AcceptLoop, this);
  } catch (const std::system_error& e) {
    running_.store(false);
    ::close(fd);
    listen_fd_ = -1;
    return Status::IOError(std::string("accept thread: ") + e.what());
  }
  return Status::OK();
}

void RpcServer::Stop() {
  std::lock_guard<std::mutex> lifecycle(lifecycle_mu_);
  {
    std::lock_guard<std::mutex> lock(mu_);
    running_.store(false);
    for (auto& entry : contexts_) entry.second->Cancel();
    for (int fd : client_fds_) ::shutdown(fd, SHUT_RDWR);
  }
  if (listen_fd_ >= 0) {
    ::shutdown(listen_fd_, SHUT_RDWR);
  }
  if (accept_thread_.joinable()) {
    accept_thread_.join();
  }
  if (listen_fd_ >= 0) {
    ::close(listen_fd_);
    listen_fd_ = -1;
  }
  for (auto& worker : client_threads_) {
    if (worker.thread.joinable()) {
      worker.thread.join();
      std::lock_guard<std::mutex> lock(mu_);
      --counters_.completed_unjoined_workers;
    }
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    client_threads_.clear();
  }
}

void RpcServer::AcceptLoop() {
  while (running_.load()) {
    ReapWorkers();
    pollfd ready{listen_fd_, POLLIN, 0};
    int n = ::poll(&ready, 1, 100);
    if (!running_.load()) break;
    if (n == 0 || (n < 0 && errno == EINTR)) continue;
    if (n < 0 || !(ready.revents & POLLIN)) break;
    sockaddr_in peer {};
    socklen_t plen = sizeof(peer);
    const int cfd =
        ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&peer), &plen);
    if (cfd < 0) {
      if (!running_.load()) {
        break;
      }
      if (errno == EINTR || errno == EAGAIN) {
        continue;
      }
      // listen_fd 被关闭时也会失败，退出循环。
      break;
    }
    std::lock_guard<std::mutex> lock(mu_);
    if (!running_.load()) {
      ::close(cfd);
      break;
    }
    if (client_fds_.size() >= max_connections_) {
      ++counters_.rejected_connections;
      ++counters_.rejected_capacity;
      ::close(cfd);
      continue;
    }
    bool registered = false;
    try {
      auto finished = std::make_shared<std::atomic<bool>>(false);
      client_threads_.reserve(client_threads_.size() + 1);
      client_fds_.insert(cfd);
      registered = true;
      counters_.peak_active_connections =
          std::max(counters_.peak_active_connections, client_fds_.size());
      ++counters_.active_workers;
      Worker worker;
      worker.finished = finished;
      worker.thread = std::thread([this, cfd, finished] {
        ServeClient(cfd);
        {
          std::lock_guard<std::mutex> lock(mu_);
          --counters_.active_workers;
          ++counters_.completed_unjoined_workers;
          finished->store(true);
        }
      });
      client_threads_.push_back(std::move(worker));
      ++counters_.accepted_connections;
    } catch (const std::exception&) {
      if (registered) {
        client_fds_.erase(cfd);
        --counters_.active_workers;
      }
      ++counters_.rejected_connections;
      ++counters_.rejected_worker_start;
      ::close(cfd);
    }
  }
  ReapWorkers();
}

void RpcServer::ReapWorkers() {
  std::vector<std::thread> done;
  {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = client_threads_.begin();
    while (it != client_threads_.end()) {
      if (it->finished->load()) {
        done.push_back(std::move(it->thread));
        it = client_threads_.erase(it);
      } else {
        ++it;
      }
    }
  }
  for (auto& thread : done) {
    thread.join();
    std::lock_guard<std::mutex> lock(mu_);
    --counters_.completed_unjoined_workers;
  }
}

void RpcServer::ServeClient(int client_fd) {
  bool probed_v2 = false;
  bool negotiated_v2 = false;
  bool business_seen = false;
  while (running_.load()) {
    std::string req;
    size_t reserved = 0;
    uint64_t fragment_request_id = 0;
    auto release_reassembly = [&] {
      if (reserved != 0) {
        std::lock_guard<std::mutex> lock(mu_);
        counters_.reassembly_bytes_in_use -= reserved;
        reserved = 0;
      }
    };
    Status s = ReadServerFrame(client_fd, &req, idle_timeout_, frame_timeout_);
    if (!s.ok()) {
      if (s.message().find("deadline exceeded") != std::string::npos) {
        std::lock_guard<std::mutex> lock(mu_);
        ++counters_.timed_out_requests;
      }
      break;
    }
    const auto request_deadline = Clock::now() + request_timeout_;
    RpcHeader header;
    std::string body;
    s = DecodePayload(req.substr(0, kRpcHeaderSize), &header, &body);
    if (!s.ok()) break;
    if (header.type == MsgType::kFragment) {
      if (!negotiated_v2) break;
      Fragment first;
      s = DecodeFragment(req, &first);
      if (!s.ok() || first.direction != 0 || first.index != 0) break;
      fragment_request_id = first.request_id;
      {
        std::lock_guard<std::mutex> lock(mu_);
        const size_t used = counters_.payload_bytes_in_use +
                            counters_.reassembly_bytes_in_use;
        if (!running_.load() || first.total > payload_budget_ - used) {
          ++counters_.rejected_budget;
          break;
        }
        counters_.reassembly_bytes_in_use += first.total;
        reserved = first.total;
      }
      std::string logical;
      logical.reserve(first.total);
      logical.append(first.data);
      for (uint32_t index = 1; index < first.count; ++index) {
        std::string next;
        s = ReadServerFrame(client_fd, &next, idle_timeout_, frame_timeout_,
                            request_deadline);
        if (!s.ok()) break;
        Fragment part;
        s = DecodeFragment(next, &part);
        if (!s.ok()) break;
        if (part.direction != 0 || part.index != index ||
            part.request_id != first.request_id ||
            part.count != first.count || part.total != first.total) {
          s = Status::Corruption("out-of-order request fragment");
          break;
        }
        logical.append(part.data);
      }
      if (!s.ok() || logical.size() != first.total) {
        if (s.message().find("deadline exceeded") != std::string::npos) {
          std::lock_guard<std::mutex> lock(mu_);
          ++counters_.timed_out_requests;
        }
        release_reassembly();
        break;
      }
      req = std::move(logical);
    }
    s = DecodePayload(req, &header, &body);
    if (!s.ok()) { release_reassembly(); break; }
    if (reserved && (header.request_id != fragment_request_id ||
                     header.type == MsgType::kFragment)) {
      release_reassembly();
      break;
    }
    s = ValidateRequest(header.type, body);
    if (!s.ok()) { release_reassembly(); break; }
    if (header.type == MsgType::kPing) {
      Ping ping;
      s = DecodePing(body, &ping);
      if (!s.ok()) break;
      if (ping.nonce == "MiniKV/v2/hello-probe") {
        if (reserved || business_seen) { release_reassembly(); break; }
        RpcHeader reply = header;
        reply.type = MsgType::kPong;
        std::string reply_body, reply_payload;
        s = EncodePong(Pong{"MiniKV/v2/available"}, &reply_body);
        if (s.ok()) s = EncodePayload(reply, reply_body, &reply_payload);
        if (s.ok()) s = WriteServerFrame(client_fd, reply_payload,
                                         frame_timeout_, Clock::now() + request_timeout_);
        if (!s.ok()) break;
        probed_v2 = true;
        continue;
      }
    }
    if (header.type == MsgType::kHello) {
      if (reserved) { release_reassembly(); break; }
      if (!probed_v2 || negotiated_v2 || business_seen) break;
      RpcHeader reply = header;
      reply.type = MsgType::kHelloAck;
      std::string reply_payload;
      s = EncodePayload(reply, std::string(1, '\x02'), &reply_payload);
      if (s.ok()) s = WriteServerFrame(client_fd, reply_payload,
                                       frame_timeout_, Clock::now() + request_timeout_);
      if (!s.ok()) break;
      negotiated_v2 = true;
      continue;
    }
    auto payload = std::make_shared<const std::string>(std::move(req));
    auto context = std::make_shared<RpcRequestContext>(
        request_deadline, payload);
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (!running_.load()) {
        if (reserved) counters_.reassembly_bytes_in_use -= reserved;
        reserved = 0;
        break;
      }
      const size_t used = counters_.payload_bytes_in_use +
                          counters_.reassembly_bytes_in_use;
      if (!reserved && payload->size() > payload_budget_ - used) {
        ++counters_.rejected_budget;
        break;
      }
      if (reserved) {
        counters_.reassembly_bytes_in_use -= reserved;
        reserved = 0;
      }
      counters_.payload_bytes_in_use += payload->size();
      ++counters_.active_handlers;
      contexts_[client_fd] = context;
    }
    business_seen = true;
    std::string resp;
    if (context->Cancelled()) {
      s = Status::IOError("request cancelled before dispatch");
    } else {
      try {
        if (context_handler_) s = context_handler_(context->Payload(), &resp, *context);
        else {
          context->MarkBusinessStarted();  // Legacy handler has no safe-point contract.
          s = handler_(context->Payload(), &resp);
        }
      } catch (const std::exception& e) {
        s = Status::IOError(std::string("handler exception: ") + e.what());
      } catch (...) {
        s = Status::IOError("handler exception");
      }
    }
    const bool stopped = context->StopRequested();
    const bool expired = context->DeadlineExpired();
    {
      std::lock_guard<std::mutex> lock(mu_);
      --counters_.active_handlers;
      RpcRequestCompletion completion = RpcRequestCompletion::kHandlerFailed;
      if (s.ok()) completion = RpcRequestCompletion::kBusinessCompleted;
      else if ((stopped || expired) && !context->BusinessStarted())
        completion = RpcRequestCompletion::kCancelled;
      if (context->PublishOnce(completion)) {
        if (completion == RpcRequestCompletion::kBusinessCompleted)
          ++counters_.completed_requests;
        else if (completion == RpcRequestCompletion::kCancelled)
          ++counters_.cancelled_requests;
        else ++counters_.failed_requests;
      }
      if (expired) ++counters_.timed_out_requests;
    }
    if (s.ok() && running_.load() && !context->Cancelled())
      s = WriteServerMessage(client_fd, resp, negotiated_v2, frame_timeout_,
                             context->Deadline());
    else if (s.ok()) s = Status::IOError("response cancelled after business completion");
    if (s.ok()) {
      context->MarkResponseSent();
      std::lock_guard<std::mutex> lock(mu_);
      ++counters_.responses_sent;
    } else if (!expired && context->DeadlineExpired()) {
      std::lock_guard<std::mutex> lock(mu_);
      ++counters_.timed_out_requests;
    }
    {
      std::lock_guard<std::mutex> lock(mu_);
      counters_.payload_bytes_in_use -= context->PayloadBytes();
      contexts_.erase(client_fd);
    }
    if (!s.ok()) {
      // Protocol errors terminate the current connection.
      break;
    }
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    client_fds_.erase(client_fd);
  }
  ::close(client_fd);
}

}  // namespace rpc
}  // namespace minikv
