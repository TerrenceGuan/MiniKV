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
#include <chrono>
#include <cstring>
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
                       std::chrono::milliseconds frame) {
  char length_bytes[4];
  Status s = ReadExact(fd, length_bytes, 1, Clock::now() + idle);
  if (!s.ok()) return s;
  const auto deadline = Clock::now() + frame;
  s = ReadExact(fd, length_bytes + 1, 3, deadline);
  if (!s.ok()) return s;
  uint32_t length = DecodeFixed32(length_bytes);
  if (length < kRpcHeaderSize || length > kRpcMaxPayload)
    return Status::Corruption("invalid frame length");
  payload->assign(length, '\0');
  return ReadExact(fd, &(*payload)[0], length, deadline);
}

Status WriteServerFrame(int fd, const std::string& payload,
                        std::chrono::milliseconds frame) {
  std::string encoded;
  Status s = EncodeFrame(payload, &encoded);
  if (!s.ok()) return s;
  const auto deadline = Clock::now() + frame;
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

Status ValidateRequest(MsgType type, const std::string& body) {
  switch (type) {
    case MsgType::kPing: { Ping value; return DecodePing(body, &value); }
    case MsgType::kKvPutReq: { KvPutReq value; return DecodeKvPutReq(body, &value); }
    case MsgType::kKvGetReq: { KvGetReq value; return DecodeKvGetReq(body, &value); }
    case MsgType::kKvDeleteReq: { KvDeleteReq value; return DecodeKvDeleteReq(body, &value); }
    case MsgType::kRaftRequestVoteReq: { RaftRequestVoteReq value; return DecodeRaftRequestVoteReq(body, &value); }
    case MsgType::kRaftAppendEntriesReq: { RaftAppendEntriesReq value; return DecodeRaftAppendEntriesReq(body, &value); }
    case MsgType::kRaftInstallSnapshotReq: { RaftInstallSnapshotReq value; return DecodeRaftInstallSnapshotReq(body, &value); }
    default: return Status::Corruption("unexpected request type");
  }
}
}  // namespace

RpcServer::RpcServer() = default;

RpcServer::~RpcServer() { Stop(); }

void RpcServer::SetHandler(RpcHandler handler) { handler_ = std::move(handler); }

Status RpcServer::SetMaxConnections(size_t limit) {
  if (running_.load()) return Status::InvalidArgument("server running");
  if (limit == 0) return Status::InvalidArgument("zero connection limit");
  max_connections_ = limit;
  return Status::OK();
}

Status RpcServer::SetTimeouts(std::chrono::milliseconds idle,
                              std::chrono::milliseconds frame) {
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

Status RpcServer::Start(const std::string& host, uint16_t port) {
  if (running_.load()) {
    return Status::InvalidArgument("server already running");
  }
  if (!handler_) {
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
  accept_thread_ = std::thread(&RpcServer::AcceptLoop, this);
  return Status::OK();
}

void RpcServer::Stop() {
  if (!running_.exchange(false)) {
    if (listen_fd_ >= 0) {
      ::close(listen_fd_);
      listen_fd_ = -1;
    }
    return;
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
  {
    std::lock_guard<std::mutex> lock(mu_);
    for (int fd : client_fds_) ::shutdown(fd, SHUT_RDWR);
  }
  for (auto& worker : client_threads_) {
    if (worker.thread.joinable()) worker.thread.join();
  }
  client_threads_.clear();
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
      ::close(cfd);
      continue;
    }
    client_fds_.insert(cfd);
    auto finished = std::make_shared<std::atomic<bool>>(false);
    Worker worker;
    worker.finished = finished;
    worker.thread = std::thread([this, cfd, finished] {
      ServeClient(cfd);
      finished->store(true);
    });
    client_threads_.push_back(std::move(worker));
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
  for (auto& thread : done) thread.join();
}

void RpcServer::ServeClient(int client_fd) {
  while (running_.load()) {
    std::string req;
    Status s = ReadServerFrame(client_fd, &req, idle_timeout_, frame_timeout_);
    if (!s.ok()) {
      break;
    }
    RpcHeader header;
    std::string body;
    s = DecodePayload(req, &header, &body);
    if (!s.ok()) break;
    s = ValidateRequest(header.type, body);
    if (!s.ok()) break;
    std::string resp;
    if (handler_) {
      s = handler_(req, &resp);
    } else {
      s = Status::IOError("no handler");
    }
    if (!s.ok()) {
      // Protocol errors terminate the current connection.
      break;
    }
    s = WriteServerFrame(client_fd, resp, frame_timeout_);
    if (!s.ok()) {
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
