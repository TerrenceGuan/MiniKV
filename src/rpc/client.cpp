#include "rpc/client.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <limits>
#include <thread>
#include <vector>

#include "engine/coding.h"
#include "rpc/codec.h"

namespace minikv {
namespace rpc {
namespace {

using Clock = std::chrono::steady_clock;
using Deadline = Clock::time_point;

bool ResponseType(MsgType request, MsgType* response) {
  switch (request) {
    case MsgType::kPing:
      *response = MsgType::kPong;
      return true;
    case MsgType::kKvPutReq:
      *response = MsgType::kKvPutResp;
      return true;
    case MsgType::kKvGetReq:
      *response = MsgType::kKvGetResp;
      return true;
    case MsgType::kKvDeleteReq:
      *response = MsgType::kKvDeleteResp;
      return true;
    case MsgType::kRaftRequestVoteReq:
      *response = MsgType::kRaftRequestVoteResp;
      return true;
    case MsgType::kRaftAppendEntriesReq:
      *response = MsgType::kRaftAppendEntriesResp;
      return true;
    case MsgType::kRaftInstallSnapshotReq:
      *response = MsgType::kRaftInstallSnapshotResp;
      return true;
    case MsgType::kHello:
      *response = MsgType::kHelloAck;
      return true;
    default:
      return false;
  }
}

bool Cancelled(const std::atomic<bool>* flag) {
  return flag != nullptr && flag->load();
}

Status WaitReady(int fd, short events, Deadline deadline,
                 const std::atomic<bool>* cancelled) {
  while (true) {
    if (Cancelled(cancelled)) {
      return Status::IOError("rpc cancelled");
    }
    const auto now = Clock::now();
    if (now >= deadline) {
      return Status::IOError("rpc deadline exceeded");
    }
    auto remaining =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
    int timeout = static_cast<int>(
        std::min<int64_t>(remaining.count(), std::numeric_limits<int>::max()));
    if (timeout == 0) {
      timeout = 1;
    }
    if (cancelled != nullptr) {
      timeout = std::min(timeout, 20);
    }
    pollfd pfd{fd, events, 0};
    int ready = ::poll(&pfd, 1, timeout);
    if (ready > 0) {
      if (Cancelled(cancelled)) {
        return Status::IOError("rpc cancelled");
      }
      if (Clock::now() >= deadline) {
        return Status::IOError("rpc deadline exceeded");
      }
      return Status::OK();
    }
    if (ready == 0) {
      continue;
    }
    if (errno != EINTR) {
      return Status::IOError(std::string("poll: ") + std::strerror(errno));
    }
  }
}

Status WriteUntil(int fd, const char* data, size_t n, Deadline deadline,
                  bool* send_attempted, const std::atomic<bool>* cancelled) {
  size_t off = 0;
  while (off < n) {
    Status s = WaitReady(fd, POLLOUT, deadline, cancelled);
    if (!s.ok()) {
      return s;
    }
    *send_attempted = true;
    ssize_t w = ::send(fd, data + off, n - off, MSG_NOSIGNAL | MSG_DONTWAIT);
    if (w > 0) {
      off += static_cast<size_t>(w);
      continue;
    }
    if (w < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
      continue;
    }
    return Status::IOError(std::string("send: ") + std::strerror(errno));
  }
  return Status::OK();
}

Status ReadUntil(int fd, char* data, size_t n, Deadline deadline,
                 const std::atomic<bool>* cancelled, bool* peer_closed) {
  size_t off = 0;
  while (off < n) {
    Status s = WaitReady(fd, POLLIN, deadline, cancelled);
    if (!s.ok()) {
      return s;
    }
    ssize_t r = ::recv(fd, data + off, n - off, MSG_DONTWAIT);
    if (r > 0) {
      off += static_cast<size_t>(r);
      continue;
    }
    if (r == 0) {
      if (peer_closed) {
        *peer_closed = true;
      }
      return Status::IOError("peer closed");
    }
    if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
      continue;
    }
    return Status::IOError(std::string("recv: ") + std::strerror(errno));
  }
  return Status::OK();
}

Status ReadFrameUntil(int fd, std::string* payload, Deadline deadline,
                      const std::atomic<bool>* cancelled,
                      bool* peer_closed = nullptr) {
  char length_bytes[4];
  Status s = ReadUntil(fd, length_bytes, 4, deadline, cancelled, peer_closed);
  if (!s.ok()) {
    return s;
  }
  const uint32_t length = DecodeFixed32(length_bytes);
  if (length < kRpcHeaderSize || length > kRpcMaxPayload) {
    return Status::Corruption("invalid response frame length");
  }
  payload->assign(length, '\0');
  return ReadUntil(fd, &(*payload)[0], length, deadline, cancelled,
                   peer_closed);
}

Status IoWriteAll(int fd, const char* data, size_t n) {
  size_t off = 0;
  while (off < n) {
    const ssize_t w = ::send(fd, data + off, n - off, MSG_NOSIGNAL);
    if (w < 0) {
      if (errno == EINTR) {
        continue;
      }
      return Status::IOError(std::string("send: ") + std::strerror(errno));
    }
    if (w == 0) {
      return Status::IOError("send returned 0");
    }
    off += static_cast<size_t>(w);
  }
  return Status::OK();
}

Status IoReadExact(int fd, char* data, size_t n) {
  size_t off = 0;
  while (off < n) {
    const ssize_t r = ::recv(fd, data + off, n - off, 0);
    if (r < 0) {
      if (errno == EINTR) {
        continue;
      }
      return Status::IOError(std::string("recv: ") + std::strerror(errno));
    }
    if (r == 0) {
      return Status::IOError("peer closed");
    }
    off += static_cast<size_t>(r);
  }
  return Status::OK();
}

}  // 命名空间

Status WriteFrame(int fd, const std::string& payload) {
  std::string frame;
  Status s = EncodeFrame(payload, &frame);
  if (!s.ok()) {
    return s;
  }
  return IoWriteAll(fd, frame.data(), frame.size());
}

Status ReadFrame(int fd, std::string* payload) {
  char lenbuf[4];
  Status s = IoReadExact(fd, lenbuf, 4);
  if (!s.ok()) {
    return s;
  }
  const uint32_t len = DecodeFixed32(lenbuf);
  if (len < kRpcHeaderSize || len > kRpcMaxPayload) {
    return Status::Corruption("invalid frame length");
  }
  payload->assign(static_cast<size_t>(len), '\0');
  if (len == 0) {
    return Status::OK();
  }
  return IoReadExact(fd, &(*payload)[0], len);
}

RpcClient::RpcClient(RpcClientOptions options) : options_(options) {}

RpcClient::~RpcClient() {
  Close();
}

void RpcClient::Close() {
  negotiated_v2_ = false;
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

Status RpcClient::Connect(const std::string& host, uint16_t port) {
  return Connect(host, port, Clock::now() + options_.call_timeout);
}

Status RpcClient::Connect(const std::string& host, uint16_t port,
                          RpcDeadline deadline) {
  Close();
  last_outcome_ = RpcCallOutcome::kNotSent;
  auto finish = [&](Status status, RpcFailureReason reason) {
    last_outcome_ = RpcCallOutcome::kNotSent;
    last_result_ = {status, RpcCallOutcome::kNotSent, reason};
    return status;
  };
  if (options_.connect_timeout.count() <= 0 ||
      options_.call_timeout.count() <= 0 || options_.connect_attempts == 0 ||
      options_.retry_delay.count() < 0) {
    return finish(Status::InvalidArgument("invalid rpc client options"),
                  RpcFailureReason::kConnect);
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
    return finish(Status::InvalidArgument("bad host address"),
                  RpcFailureReason::kConnect);
  }
  Status failure = Status::IOError("connect not attempted");
  for (unsigned attempt = 0; attempt < options_.connect_attempts; ++attempt) {
    if (Cancelled(options_.cancelled)) {
      return finish(Status::IOError("rpc cancelled"),
                    RpcFailureReason::kCancelled);
    }
    if (Clock::now() >= deadline) {
      return finish(Status::IOError("rpc deadline exceeded"),
                    RpcFailureReason::kDeadline);
    }
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
      failure = Status::IOError(std::string("socket: ") + std::strerror(errno));
    } else {
      const int flags = ::fcntl(fd, F_GETFL, 0);
      if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        failure =
            Status::IOError(std::string("fcntl: ") + std::strerror(errno));
      } else {
        const Deadline stage =
            std::min(deadline, Clock::now() + options_.connect_timeout);
        int connected =
            ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        if (connected < 0 && errno == EINPROGRESS) {
          Status s = WaitReady(fd, POLLOUT, stage, options_.cancelled);
          if (!s.ok()) {
            failure = s;
          } else {
            int error = 0;
            socklen_t length = sizeof(error);
            if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &length) != 0) {
              error = errno;
            }
            if (error == 0) {
              connected = 0;
            } else {
              failure = Status::IOError(std::string("connect: ") +
                                        std::strerror(error));
            }
          }
        } else if (connected < 0) {
          failure =
              Status::IOError(std::string("connect: ") + std::strerror(errno));
        }
        if (connected == 0 && Clock::now() < deadline &&
            !Cancelled(options_.cancelled)) {
          fd_ = fd;
          if (!options_.enable_v2) {
            return finish(Status::OK(), RpcFailureReason::kNone);
          }
          bool legacy = false;
          bool closed_on_probe = false;
          Status negotiation = Negotiate(deadline, &legacy, &closed_on_probe);
          if (legacy) {
            Close();
            options_.enable_v2 = false;
            Status fallback = Connect(host, port, deadline);
            options_.enable_v2 = true;
            return fallback;
          }
          if (!negotiation.ok()) {
            const RpcFailureReason probe_reason = last_result_.reason;
            Close();
            if (probe_reason == RpcFailureReason::kReceive && closed_on_probe) {
              Status proof = ProbeLegacyKV(host, port, deadline);
              if (proof.ok()) {
                return finish(Status::OK(), RpcFailureReason::kNone);
              }
              const RpcFailureReason reason = last_result_.reason;
              return finish(proof, reason);
            }
            return finish(negotiation, probe_reason == RpcFailureReason::kNone
                                           ? RpcFailureReason::kProtocol
                                           : probe_reason);
          }
          negotiated_v2_ = true;
          return finish(Status::OK(), RpcFailureReason::kNone);
        }
      }
      ::close(fd);
    }
    if (attempt + 1 < options_.connect_attempts) {
      const auto wake = std::min(deadline, Clock::now() + options_.retry_delay);
      while (Clock::now() < wake && !Cancelled(options_.cancelled)) {
        std::this_thread::sleep_for(
            std::min(std::chrono::milliseconds(20),
                     std::chrono::duration_cast<std::chrono::milliseconds>(
                         wake - Clock::now())));
      }
    }
  }
  if (Cancelled(options_.cancelled)) {
    return finish(Status::IOError("rpc cancelled"),
                  RpcFailureReason::kCancelled);
  }
  if (Clock::now() >= deadline) {
    return finish(Status::IOError("rpc deadline exceeded"),
                  RpcFailureReason::kDeadline);
  }
  return finish(failure, RpcFailureReason::kConnect);
}

Status RpcClient::Negotiate(RpcDeadline deadline, bool* legacy,
                            bool* closed_on_probe) {
  constexpr char kProbe[] = "MiniKV/v2/hello-probe";
  constexpr char kAvailable[] = "MiniKV/v2/available";
  *legacy = false;
  *closed_on_probe = false;
  std::string body, request, response;
  Status s = EncodePing(Ping{kProbe}, &body);
  if (!s.ok()) {
    return s;
  }
  RpcHeader header;
  header.type = MsgType::kPing;
  s = EncodePayload(header, body, &request);
  if (!s.ok()) {
    return s;
  }
  peer_closed_during_read_ = false;
  s = Call(request, &response, deadline);
  if (!s.ok()) {
    *closed_on_probe = peer_closed_during_read_;
    return s;
  }
  RpcHeader rh;
  s = DecodePayload(response, &rh, &body);
  if (!s.ok()) {
    return s;
  }
  Pong pong;
  s = DecodePong(body, &pong);
  if (!s.ok()) {
    return s;
  }
  if (pong.nonce == kProbe) {
    *legacy = true;
    return Status::OK();
  }
  if (pong.nonce != kAvailable) {
    return Status::Corruption("unexpected Hello probe response");
  }
  header.type = MsgType::kHello;
  header.version = kRpcVersion2;
  s = EncodePayload(header, std::string(1, '\x02'), &request);
  if (!s.ok()) {
    return s;
  }
  s = Call(request, &response, deadline);
  if (!s.ok()) {
    return s;
  }
  s = DecodePayload(response, &rh, &body);
  if (!s.ok()) {
    return s;
  }
  return body == std::string(1, '\x02')
             ? Status::OK()
             : Status::Corruption("invalid HelloAck");
}

Status RpcClient::ProbeLegacyKV(const std::string& host, uint16_t port,
                                RpcDeadline deadline) {
  const bool enabled = options_.enable_v2;
  const unsigned attempts = options_.connect_attempts;
  options_.enable_v2 = false;
  options_.connect_attempts = 1;
  Status s = Connect(host, port, deadline);
  options_.enable_v2 = enabled;
  options_.connect_attempts = attempts;
  if (!s.ok()) {
    return s;
  }
  RpcHeader header;
  header.type = MsgType::kKvGetReq;
  header.request_id = UINT64_MAX;
  std::string body, request, response;
  s = EncodeKvGetReq(KvGetReq{"__MiniKV_v2_legacy_probe__"}, &body);
  if (s.ok()) {
    s = EncodePayload(header, body, &request);
  }
  if (s.ok()) {
    s = Call(request, &response, deadline);
  }
  if (s.ok()) {
    RpcHeader rh;
    s = DecodePayload(response, &rh, &body);
    if (s.ok() && (rh.type != MsgType::kKvGetResp ||
                   rh.request_id != header.request_id)) {
      s = Status::Corruption("invalid legacy probe response");
    }
    if (s.ok()) {
      KvGetResp result;
      s = DecodeKvGetResp(body, &result);
    }
  }
  if (!s.ok()) {
    const RpcFailureReason reason =
        last_result_.reason == RpcFailureReason::kNone
            ? RpcFailureReason::kProtocol
            : last_result_.reason;
    Close();
    last_result_ = {s, RpcCallOutcome::kNotSent, reason};
  }
  return s;
}

Status RpcClient::Call(const std::string& req_payload,
                       std::string* resp_payload) {
  return Call(req_payload, resp_payload, Clock::now() + options_.call_timeout);
}

Status RpcClient::Call(const std::string& req_payload,
                       std::string* resp_payload, RpcDeadline deadline) {
  last_outcome_ = RpcCallOutcome::kNotSent;
  auto finish = [&](Status status, RpcCallOutcome outcome,
                    RpcFailureReason reason) {
    last_outcome_ = outcome;
    last_result_ = {status, outcome, reason};
    return status;
  };
  if (fd_ < 0) {
    return finish(Status::IOError("client not connected"),
                  RpcCallOutcome::kNotSent, RpcFailureReason::kConnect);
  }
  if (resp_payload == nullptr) {
    return finish(Status::InvalidArgument("null resp"),
                  RpcCallOutcome::kNotSent, RpcFailureReason::kProtocol);
  }
  RpcHeader request_header;
  std::string request_body;
  Status s = DecodePayload(req_payload.substr(0, kRpcHeaderSize),
                           &request_header, &request_body);
  if (!s.ok()) {
    return finish(s, RpcCallOutcome::kNotSent, RpcFailureReason::kProtocol);
  }
  if (req_payload.size() > kRpcMaxPayload && !negotiated_v2_) {
    return finish(Status::InvalidArgument("large request requires v2"),
                  RpcCallOutcome::kNotSent, RpcFailureReason::kProtocol);
  }
  MsgType expected_response;
  if (!ResponseType(request_header.type, &expected_response)) {
    return finish(Status::InvalidArgument("unexpected request type"),
                  RpcCallOutcome::kNotSent, RpcFailureReason::kProtocol);
  }
  if (Cancelled(options_.cancelled) || Clock::now() >= deadline) {
    Close();
    const bool cancelled = Cancelled(options_.cancelled);
    return finish(
        Status::IOError(cancelled ? "rpc cancelled" : "rpc deadline exceeded"),
        RpcCallOutcome::kNotSent,
        cancelled ? RpcFailureReason::kCancelled : RpcFailureReason::kDeadline);
  }
  bool send_attempted = false;
  if (req_payload.size() <= kRpcMaxPayload) {
    std::string frame;
    s = EncodeFrame(req_payload, &frame);
    if (s.ok()) {
      s = WriteUntil(fd_, frame.data(), frame.size(), deadline, &send_attempted,
                     options_.cancelled);
    }
  } else {
    const uint32_t count = static_cast<uint32_t>(
        (req_payload.size() + kRpcFragmentData - 1) / kRpcFragmentData);
    for (uint32_t index = 0; index < count; ++index) {
      std::string fragment, frame;
      s = EncodeFragment(req_payload, 0, index, &fragment);
      if (s.ok()) {
        s = EncodeFrame(fragment, &frame);
      }
      if (s.ok()) {
        s = WriteUntil(fd_, frame.data(), frame.size(), deadline,
                       &send_attempted, options_.cancelled);
      }
      if (!s.ok()) {
        break;
      }
    }
  }
  if (!s.ok()) {
    Close();
    return finish(
        s, send_attempted ? RpcCallOutcome::kUnknown : RpcCallOutcome::kNotSent,
        Cancelled(options_.cancelled) ? RpcFailureReason::kCancelled
        : Clock::now() >= deadline    ? RpcFailureReason::kDeadline
                                      : RpcFailureReason::kSend);
  }
  peer_closed_during_read_ = false;
  s = ReadFrameUntil(fd_, resp_payload, deadline, options_.cancelled,
                     &peer_closed_during_read_);
  if (!s.ok()) {
    Close();
    return finish(s, RpcCallOutcome::kUnknown,
                  Cancelled(options_.cancelled) ? RpcFailureReason::kCancelled
                  : Clock::now() >= deadline    ? RpcFailureReason::kDeadline
                  : s.IsCorruption()            ? RpcFailureReason::kProtocol
                                                : RpcFailureReason::kReceive);
  }
  RpcHeader wire_header;
  std::string wire_body;
  s = DecodePayload(resp_payload->substr(0, kRpcHeaderSize), &wire_header,
                    &wire_body);
  if (s.ok() && wire_header.type == MsgType::kFragment) {
    if (!negotiated_v2_) {
      s = Status::Corruption("unnegotiated fragment response");
    }
    Fragment first;
    if (s.ok()) {
      s = DecodeFragment(*resp_payload, &first);
    }
    if (s.ok() && (first.direction != 1 || first.index != 0 ||
                   first.request_id != request_header.request_id)) {
      s = Status::Corruption("invalid first response fragment");
    }
    if (s.ok()) {
      std::string assembled;
      assembled.reserve(first.total);
      assembled.append(first.data);
      for (uint32_t index = 1; index < first.count; ++index) {
        std::string next;
        s = ReadFrameUntil(fd_, &next, deadline, options_.cancelled);
        if (!s.ok()) {
          break;
        }
        Fragment part;
        s = DecodeFragment(next, &part);
        if (!s.ok()) {
          break;
        }
        if (part.direction != 1 || part.index != index ||
            part.count != first.count || part.total != first.total ||
            part.request_id != first.request_id) {
          s = Status::Corruption("out-of-order response fragment");
          break;
        }
        assembled.append(part.data);
      }
      if (s.ok()) {
        *resp_payload = std::move(assembled);
      }
    }
  }
  if (!s.ok()) {
    Close();
    return finish(s, RpcCallOutcome::kUnknown,
                  Cancelled(options_.cancelled) ? RpcFailureReason::kCancelled
                  : Clock::now() >= deadline    ? RpcFailureReason::kDeadline
                                                : RpcFailureReason::kProtocol);
  }
  RpcHeader response_header;
  std::string response_body;
  s = DecodePayload(*resp_payload, &response_header, &response_body);
  if (!s.ok() || response_header.request_id != request_header.request_id ||
      response_header.type != expected_response) {
    Close();
    return finish(s.ok() ? Status::Corruption("unexpected rpc response") : s,
                  RpcCallOutcome::kUnknown, RpcFailureReason::kProtocol);
  }
  if (Cancelled(options_.cancelled) || Clock::now() >= deadline) {
    Close();
    const bool cancelled = Cancelled(options_.cancelled);
    return finish(
        Status::IOError(cancelled ? "rpc cancelled" : "rpc deadline exceeded"),
        RpcCallOutcome::kUnknown,
        cancelled ? RpcFailureReason::kCancelled : RpcFailureReason::kDeadline);
  }
  return finish(Status::OK(), RpcCallOutcome::kCompleted,
                RpcFailureReason::kNone);
}

Status RpcClient::CallPing(const std::string& nonce, std::string* echoed,
                           uint64_t request_id) {
  Ping req;
  req.nonce = nonce;
  std::string body;
  Status s = EncodePing(req, &body);
  if (!s.ok()) {
    return s;
  }
  RpcHeader header;
  header.type = MsgType::kPing;
  header.request_id = request_id;
  std::string payload;
  s = EncodePayload(header, body, &payload);
  if (!s.ok()) {
    return s;
  }
  std::string resp_payload;
  s = Call(payload, &resp_payload);
  if (!s.ok()) {
    return s;
  }
  RpcHeader rh;
  std::string rbody;
  s = DecodePayload(resp_payload, &rh, &rbody);
  if (!s.ok()) {
    Close();
    last_outcome_ = RpcCallOutcome::kUnknown;
    last_result_ = {s, last_outcome_, RpcFailureReason::kProtocol};
    return s;
  }
  if (rh.type != MsgType::kPong) {
    s = Status::Corruption("expected Pong");
    Close();
    last_outcome_ = RpcCallOutcome::kUnknown;
    last_result_ = {s, last_outcome_, RpcFailureReason::kProtocol};
    return s;
  }
  if (rh.request_id != request_id) {
    s = Status::Corruption("request_id mismatch");
    Close();
    last_outcome_ = RpcCallOutcome::kUnknown;
    last_result_ = {s, last_outcome_, RpcFailureReason::kProtocol};
    return s;
  }
  Pong pong;
  s = DecodePong(rbody, &pong);
  if (!s.ok()) {
    Close();
    last_outcome_ = RpcCallOutcome::kUnknown;
    last_result_ = {s, last_outcome_, RpcFailureReason::kProtocol};
    return s;
  }
  if (echoed != nullptr) {
    *echoed = pong.nonce;
  }
  return Status::OK();
}

}  // 命名空间 rpc
}  // 命名空间 minikv
