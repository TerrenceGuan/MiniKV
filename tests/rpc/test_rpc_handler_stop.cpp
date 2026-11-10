#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

#include <arpa/inet.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace {
using namespace minikv;
using namespace minikv::rpc;
using Clock = std::chrono::steady_clock;

int Connect(uint16_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(fd >= 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(port);
  CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  return fd;
}

template <typename Predicate>
bool WaitUntil(Predicate predicate) {
  const auto until = Clock::now() + std::chrono::seconds(2);
  while (!predicate() && Clock::now() < until)
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  return predicate();
}

std::string PingPayload() {
  RpcHeader header;
  std::string body, payload;
  CHECK_OK(EncodePing(Ping{"stop"}, &body));
  CHECK_OK(EncodePayload(header, body, &payload));
  return payload;
}

Status Echo(const std::string& request, std::string* response) {
  RpcHeader header;
  std::string body;
  Status s = DecodePayload(request, &header, &body);
  if (!s.ok()) return s;
  header.type = MsgType::kPong;
  return EncodePayload(header, body, response);
}

void CheckDrained(const RpcServer& server) {
  auto stats = server.GetStats();
  CHECK_EQ(stats.active_connections, size_t(0));
  CHECK_EQ(stats.active_workers, size_t(0));
  CHECK_EQ(stats.active_handlers, size_t(0));
  CHECK_EQ(stats.active_contexts, size_t(0));
  CHECK_EQ(stats.completed_unjoined_workers, size_t(0));
  CHECK_EQ(stats.payload_bytes_in_use, size_t(0));
  CHECK_EQ(stats.reassembly_bytes_in_use, size_t(0));
}
}  // namespace

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  {
    RpcServer server;
    CHECK_OK(server.SetContextHandler([](const std::string& request,
                                         std::string* response,
                                         const RpcRequestContext&) {
      return Echo(request, response);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int fd = Connect(server.BoundPort());
    char partial = 1;
    CHECK_EQ(::send(fd, &partial, 1, MSG_NOSIGNAL), static_cast<ssize_t>(1));
    CHECK(WaitUntil([&] { return server.ActiveConnections() == 1; }));
    const auto start = Clock::now();
    server.Stop();
    CHECK(Clock::now() - start < std::chrono::seconds(3));
    server.Stop();
    CheckDrained(server);
    ::close(fd);
  }
  {
    RpcServer server;
    CHECK_OK(server.SetContextHandler([](const std::string& request,
                                         std::string* response,
                                         const RpcRequestContext&) {
      RpcHeader header;
      std::string body;
      Status s = DecodePayload(request, &header, &body);
      if (!s.ok()) return s;
      header.type = MsgType::kPong;
      return EncodePayload(header,
                           std::string(kRpcMaxPayload - kRpcHeaderSize, 'x'),
                           response);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(fd, PingPayload()));
    CHECK(WaitUntil([&] { return server.GetStats().completed_requests == 1; }));
    CHECK(WaitUntil([&] {
      int unread = 0;
      return ::ioctl(fd, FIONREAD, &unread) == 0 && unread > 0;
    }));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    CHECK_EQ(server.GetStats().responses_sent, uint64_t(0));
    server.Stop();  // The peer never reads the large response.
    auto stats = server.GetStats();
    CHECK_EQ(stats.completed_requests, uint64_t(1));
    CHECK_EQ(stats.responses_sent, uint64_t(0));
    CheckDrained(server);
    ::close(fd);
  }
  {
    RpcServer server;
    CHECK_OK(server.SetRequestTimeout(std::chrono::milliseconds(100)));
    CHECK_OK(server.SetContextHandler([](const std::string& request,
                                         std::string* response,
                                         const RpcRequestContext&) {
      RpcHeader header;
      std::string body;
      Status s = DecodePayload(request, &header, &body);
      if (!s.ok()) return s;
      header.type = MsgType::kPong;
      return EncodePayload(header,
                           std::string(kRpcMaxPayload - kRpcHeaderSize, 'x'),
                           response);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(fd, PingPayload()));
    CHECK(WaitUntil([&] { return server.GetStats().timed_out_requests == 1; }));
    server.Stop();
    auto stats = server.GetStats();
    CHECK_EQ(stats.completed_requests, uint64_t(1));
    CHECK_EQ(stats.responses_sent, uint64_t(0));
    CheckDrained(server);
    ::close(fd);
  }
  {
    RpcServer server;
    CHECK_OK(server.SetRequestTimeout(std::chrono::milliseconds(30)));
    CHECK_OK(server.SetContextHandler([](const std::string&, std::string*,
                                         const RpcRequestContext& context) {
      std::this_thread::sleep_for(std::chrono::milliseconds(70));
      CHECK(context.DeadlineExpired());
      return Status::IOError("handler observed deadline");
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(fd, PingPayload()));
    CHECK(WaitUntil([&] { return server.GetStats().cancelled_requests == 1; }));
    server.Stop();
    auto stats = server.GetStats();
    CHECK_EQ(stats.timed_out_requests, uint64_t(1));
    CHECK_EQ(stats.responses_sent, uint64_t(0));
    CheckDrained(server);
    ::close(fd);
  }
  {
    std::mutex gate;
    std::condition_variable cv;
    bool entered = false;
    bool release = false;
    std::atomic<int> calls{0};
    RpcServer server;
    CHECK_OK(server.SetContextHandler([&](const std::string& request,
                                          std::string* response,
                                          const RpcRequestContext&) {
      ++calls;
      {
        std::unique_lock<std::mutex> lock(gate);
        entered = true;
        cv.notify_all();
        cv.wait(lock, [&] { return release; });
      }
      return Echo(request, response);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int first = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(first, PingPayload()));
    CHECK(WaitUntil([&] { std::lock_guard<std::mutex> lock(gate); return entered; }));
    int second = Connect(server.BoundPort());
    CHECK(WaitUntil([&] { return server.ActiveConnections() == 2; }));
    std::thread stop_a([&] { server.Stop(); });
    std::thread stop_b([&] { server.Stop(); });
    CHECK(WaitUntil([&] { return !server.Running(); }));
    WriteFrame(second, PingPayload()).ok();
    {
      std::lock_guard<std::mutex> lock(gate);
      release = true;
    }
    cv.notify_all();
    stop_a.join();
    stop_b.join();
    CHECK_EQ(calls.load(), 1);
    auto stats = server.GetStats();
    CHECK_EQ(stats.completed_requests + stats.cancelled_requests +
             stats.failed_requests, uint64_t(1));
    CheckDrained(server);
    ::close(first);
    ::close(second);
  }
  {
    std::atomic<bool> entered{false};
    std::atomic<bool> release{false};
    std::atomic<bool> cancellation_observed{false};
    RpcServer server;
    CHECK_OK(server.SetPayloadBudget(kRpcMaxPayload));
    CHECK_OK(server.SetContextHandler([&](const std::string& request,
                                          std::string* response,
                                          const RpcRequestContext& context) {
      entered = true;
      while (!release.load()) std::this_thread::sleep_for(std::chrono::milliseconds(2));
      cancellation_observed = context.Cancelled();
      CHECK_EQ(context.PayloadBytes(), request.size());
      RpcHeader header;
      std::string body, out;
      CHECK_OK(DecodePayload(request, &header, &body));
      header.type = MsgType::kRaftInstallSnapshotResp;
      CHECK_OK(EncodeRaftInstallSnapshotResp(RaftInstallSnapshotResp{1, 1}, &out));
      return EncodePayload(header, out, response);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    RpcHeader header;
    header.type = MsgType::kRaftInstallSnapshotReq;
    std::string body, payload;
    RaftInstallSnapshotReq snapshot;
    snapshot.data.assign(9 * 1024 * 1024, 's');
    CHECK_OK(EncodeRaftInstallSnapshotReq(snapshot, &body));
    CHECK_OK(EncodePayload(header, body, &payload));
    int fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(fd, payload));
    CHECK(WaitUntil([&] { return entered.load(); }));
    int rejected = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(rejected, payload));
    CHECK(WaitUntil([&] { return server.GetStats().rejected_budget == 1; }));
    CHECK_EQ(server.GetStats().active_handlers, size_t(1));
    std::thread stopper([&] { server.Stop(); });
    CHECK(WaitUntil([&] { return !server.Running(); }));
    auto in_flight = server.GetStats();
    CHECK_EQ(in_flight.active_handlers, size_t(1));
    CHECK(in_flight.payload_bytes_in_use >= snapshot.data.size());
    release = true;
    stopper.join();
    CHECK(cancellation_observed.load());
    CheckDrained(server);
    ::close(fd);
    ::close(rejected);
  }
  return minikv::test::Report("test_rpc_handler_stop");
}
