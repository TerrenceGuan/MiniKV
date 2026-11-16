#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>

#include "cluster/kv_rpc.h"
#include "raft/tcp_transport.h"
#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  using Clock = std::chrono::steady_clock;
  std::atomic<int> mode{0};  // 0 正常，1 丢响应，2 慢响应，3 临近截止时间
  std::atomic<int> handled{0};
  RpcServer server;
  server.SetHandler([&](const std::string& request, std::string* response) {
    ++handled;
    const int this_mode = mode.load();
    if (this_mode == 1) {
      return Status::IOError("injected lost response");
    }
    if (this_mode == 2) {
      std::this_thread::sleep_for(std::chrono::milliseconds(230));
    }
    if (this_mode == 3) {
      std::this_thread::sleep_for(std::chrono::milliseconds(95));
    }
    RpcHeader header;
    std::string body;
    Status s = DecodePayload(request, &header, &body);
    if (!s.ok()) {
      return s;
    }
    std::string out;
    if (header.type == MsgType::kKvPutReq) {
      header.type = MsgType::kKvPutResp;
      s = EncodeKvPutResp(KvPutResp{0, ""}, &out);
    } else if (header.type == MsgType::kRaftRequestVoteReq) {
      header.type = MsgType::kRaftRequestVoteResp;
      s = EncodeRaftRequestVoteResp(RaftRequestVoteResp{1, 1}, &out);
    } else if (header.type == MsgType::kPing) {
      header.type = MsgType::kPong;
      out = body;
    } else {
      return Status::InvalidArgument("unexpected request");
    }
    return s.ok() ? EncodePayload(header, out, response) : s;
  });
  CHECK_OK(server.Start("127.0.0.1", 0));
  RpcClientOptions options;
  options.call_timeout = std::chrono::milliseconds(110);
  options.connect_attempts = 2;
  cluster::RemoteClusterClient remote("127.0.0.1", server.BoundPort(), options);
  raft::TcpRaftTransport raft({{2, {"127.0.0.1", server.BoundPort()}}},
                              options);
  RpcCallResult result;

  mode = 1;
  Status s = remote.Put("lost", "value", &result);
  CHECK(!s.ok());
  CHECK(result.outcome == RpcCallOutcome::kUnknown);
  CHECK(result.reason == RpcFailureReason::kReceive);
  CHECK_EQ(handled.load(), 1);  // Put 仅处理一次，没有重放。

  mode = 2;
  const auto start = Clock::now();
  s = remote.Put("slow", "value", &result);
  CHECK(!s.ok());
  CHECK(result.outcome == RpcCallOutcome::kUnknown);
  CHECK(result.reason == RpcFailureReason::kDeadline);
  CHECK(Clock::now() - start < std::chrono::milliseconds(200));

  RaftRequestVoteResp vote_response;
  s = raft.SendRequestVoteDetailed(2, RaftRequestVoteReq{1, 1, 0, 0},
                                   &vote_response, &result);
  CHECK(!s.ok());
  CHECK(result.outcome == RpcCallOutcome::kUnknown);
  CHECK(result.reason == RpcFailureReason::kDeadline);

  std::atomic<bool> cancelled{false};
  options.cancelled = &cancelled;
  options.call_timeout = std::chrono::milliseconds(500);
  cluster::RemoteClusterClient cancellable("127.0.0.1", server.BoundPort(),
                                           options);
  std::thread cancel([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    cancelled = true;
  });
  s = cancellable.Put("cancelled", "value", &result);
  cancel.join();
  CHECK(!s.ok());
  CHECK(result.outcome == RpcCallOutcome::kUnknown);
  CHECK(result.reason == RpcFailureReason::kCancelled);
  cancelled = false;
  mode = 0;
  CHECK_OK(cancellable.Put("fresh", "value", &result));
  CHECK(result.outcome == RpcCallOutcome::kCompleted);
  CHECK(result.reason == RpcFailureReason::kNone);

  mode = 3;
  RpcClientOptions race_options;
  race_options.call_timeout = std::chrono::milliseconds(100);
  cluster::RemoteClusterClient racing("127.0.0.1", server.BoundPort(),
                                      race_options);
  for (int i = 0; i < 8; ++i) {
    s = racing.Put("race", "value", &result);
    CHECK(s.code() == result.status.code());
    CHECK((s.ok() && result.outcome == RpcCallOutcome::kCompleted &&
           result.reason == RpcFailureReason::kNone) ||
          (!s.ok() && result.outcome == RpcCallOutcome::kUnknown &&
           result.reason == RpcFailureReason::kDeadline));
  }
  mode = 0;

  // Connect 与 Call 之间的工作也受同一绝对截止时间约束。
  RpcClient direct(options);
  const auto shared = Clock::now() + std::chrono::milliseconds(170);
  CHECK_OK(direct.Connect("127.0.0.1", server.BoundPort(), shared));
  std::this_thread::sleep_for(std::chrono::milliseconds(110));
  mode = 2;
  RpcHeader ping_header;
  ping_header.request_id = 42;
  std::string ping_body, ping_payload, pong_payload;
  CHECK_OK(EncodePing(Ping{"budget"}, &ping_body));
  CHECK_OK(EncodePayload(ping_header, ping_body, &ping_payload));
  s = direct.Call(ping_payload, &pong_payload, shared);
  CHECK(!s.ok());
  CHECK(direct.LastResult().reason == RpcFailureReason::kDeadline);
  CHECK(Clock::now() - shared < std::chrono::milliseconds(100));

  // 连接被拒后可重试，但所有尝试共用同一截止时间。
  int unused = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(unused >= 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  CHECK(::bind(unused, reinterpret_cast<sockaddr*>(&address),
               sizeof(address)) == 0);
  socklen_t size = sizeof(address);
  CHECK(::getsockname(unused, reinterpret_cast<sockaddr*>(&address), &size) ==
        0);
  const uint16_t unused_port = ntohs(address.sin_port);
  ::close(unused);
  RpcClientOptions retry_options;
  retry_options.connect_attempts = 4;
  retry_options.retry_delay = std::chrono::milliseconds(80);
  RpcClient retry(retry_options);
  const auto retry_start = Clock::now();
  s = retry.Connect("127.0.0.1", unused_port,
                    retry_start + std::chrono::milliseconds(130));
  CHECK(!s.ok());
  CHECK(retry.LastResult().outcome == RpcCallOutcome::kNotSent);
  CHECK(retry.LastResult().reason == RpcFailureReason::kDeadline);
  CHECK(Clock::now() - retry_start < std::chrono::milliseconds(230));

  int trickle_listener = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(trickle_listener >= 0);
  sockaddr_in trickle_addr{};
  trickle_addr.sin_family = AF_INET;
  trickle_addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  trickle_addr.sin_port = 0;
  CHECK(::bind(trickle_listener, reinterpret_cast<sockaddr*>(&trickle_addr),
               sizeof(trickle_addr)) == 0);
  CHECK(::listen(trickle_listener, 1) == 0);
  socklen_t trickle_size = sizeof(trickle_addr);
  CHECK(::getsockname(trickle_listener,
                      reinterpret_cast<sockaddr*>(&trickle_addr),
                      &trickle_size) == 0);
  std::thread trickle_peer([&] {
    int fd = ::accept(trickle_listener, nullptr, nullptr);
    CHECK(fd >= 0);
    std::string request;
    CHECK_OK(ReadFrame(fd, &request));
    RpcHeader request_header;
    std::string request_body;
    CHECK_OK(DecodePayload(request, &request_header, &request_body));
    request_header.type = MsgType::kKvPutResp;
    std::string response_body, response_payload, response_frame;
    CHECK_OK(EncodeKvPutResp(KvPutResp{0, ""}, &response_body));
    CHECK_OK(EncodePayload(request_header, response_body, &response_payload));
    CHECK_OK(EncodeFrame(response_payload, &response_frame));
    for (char byte : response_frame) {
      if (::send(fd, &byte, 1, MSG_NOSIGNAL) != 1) {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(40));
    }
    ::close(fd);
  });
  RpcClientOptions trickle_options;
  trickle_options.call_timeout = std::chrono::milliseconds(130);
  cluster::RemoteClusterClient trickle_kv(
      "127.0.0.1", ntohs(trickle_addr.sin_port), trickle_options);
  const auto trickle_start = Clock::now();
  s = trickle_kv.Put("trickle", "value", &result);
  CHECK(!s.ok());
  CHECK(result.outcome == RpcCallOutcome::kUnknown);
  CHECK(result.reason == RpcFailureReason::kDeadline);
  CHECK(Clock::now() - trickle_start < std::chrono::milliseconds(230));
  trickle_peer.join();
  ::close(trickle_listener);

  retry_options.call_timeout = std::chrono::milliseconds(130);
  cluster::RemoteClusterClient missing_kv("127.0.0.1", unused_port,
                                          retry_options);
  s = missing_kv.Put("never-sent", "value", &result);
  CHECK(!s.ok());
  CHECK(result.outcome == RpcCallOutcome::kNotSent);
  CHECK(result.reason == RpcFailureReason::kDeadline);
  raft::TcpRaftTransport missing_raft({{2, {"127.0.0.1", unused_port}}},
                                      retry_options);
  s = missing_raft.SendRequestVoteDetailed(2, RaftRequestVoteReq{1, 1, 0, 0},
                                           &vote_response, &result);
  CHECK(!s.ok());
  CHECK(result.outcome == RpcCallOutcome::kNotSent);
  CHECK(result.reason == RpcFailureReason::kDeadline);
  server.Stop();
  return minikv::test::Report("test_rpc_business_deadline");
}
