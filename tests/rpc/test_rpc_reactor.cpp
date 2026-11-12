#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

#include <arpa/inet.h>
#include <dirent.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

namespace {
using namespace minikv;
using namespace minikv::rpc;
using Clock = std::chrono::steady_clock;

size_t OpenFds() {
  DIR* directory = ::opendir("/proc/self/fd");
  CHECK(directory != nullptr);
  size_t count = 0;
  while (::readdir(directory) != nullptr) ++count;
  ::closedir(directory);
  return count;
}

int Connect(uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(fd >= 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(port);
  CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&address),
                  sizeof(address)) == 0);
  timeval timeout{2, 0};
  ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  return fd;
}

std::string PingRequest(uint64_t id) {
  RpcHeader header;
  header.request_id = id;
  std::string body, request;
  CHECK_OK(EncodePing(Ping{"reactor"}, &body));
  CHECK_OK(EncodePayload(header, body, &request));
  return request;
}

Status Echo(const std::string& request, std::string* response) {
  RpcHeader header;
  std::string body;
  Status s = DecodePayload(request, &header, &body);
  if (!s.ok()) return s;
  header.type = MsgType::kPong;
  return EncodePayload(header, body, response);
}

template <typename Predicate>
bool Wait(Predicate predicate) {
  const auto until = Clock::now() + std::chrono::seconds(3);
  while (!predicate() && Clock::now() < until)
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  return predicate();
}

void ReadPong(int fd, uint64_t id) {
  std::string response, body;
  RpcHeader header;
  CHECK_OK(ReadFrame(fd, &response));
  CHECK_OK(DecodePayload(response, &header, &body));
  CHECK(header.type == MsgType::kPong);
  CHECK_EQ(header.request_id, id);
  Pong pong;
  CHECK_OK(DecodePong(body, &pong));
  CHECK_EQ(pong.nonce, std::string("reactor"));
}

void CheckDrained(const RpcServer& server) {
  const auto stats = server.GetStats();
  CHECK_EQ(stats.active_connections, size_t(0));
  CHECK_EQ(stats.active_workers, size_t(0));
  CHECK_EQ(stats.active_handlers, size_t(0));
  CHECK_EQ(stats.active_contexts, size_t(0));
  CHECK_EQ(stats.queued_tasks, size_t(0));
  CHECK_EQ(stats.queued_completions, size_t(0));
  CHECK_EQ(stats.completed_unjoined_workers, size_t(0));
  CHECK_EQ(stats.payload_bytes_in_use, size_t(0));
  CHECK_EQ(stats.reassembly_bytes_in_use, size_t(0));
  CHECK_EQ(stats.response_bytes_in_use, size_t(0));
}
}  // namespace

int main() {
  const size_t initial_fds = OpenFds();
  {
    RpcServer server;
    CHECK_OK(server.SetHandler(Echo));
    CHECK_OK(server.SetMaxConnections(128));
    CHECK_OK(server.SetHandlerPool(2, 4));
    CHECK_OK(server.Start("127.0.0.1", 0));
    std::vector<int> fds;
    for (int i = 0; i < 80; ++i) fds.push_back(Connect(server.BoundPort()));
    CHECK(Wait([&] { return server.ActiveConnections() == 80; }));
    CHECK_EQ(server.GetStats().active_workers, size_t(2));
    for (int fd : fds) ::close(fd);
    server.Stop();
    CheckDrained(server);
  }
  {
    RpcServer server;
    CHECK_OK(server.SetHandler(Echo));
    CHECK_OK(server.SetIoBudget(4096));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int incomplete = Connect(server.BoundPort());
    int fast = Connect(server.BoundPort());
    std::string body, payload, frame;
    RpcHeader header;
    CHECK_OK(EncodePing(Ping{std::string(8 * 1024 * 1024, 's')}, &body));
    CHECK_OK(EncodePayload(header, body, &payload));
    CHECK_OK(EncodeFrame(payload, &frame));
    CHECK_EQ(::send(incomplete, frame.data(), 65536, MSG_NOSIGNAL),
             static_cast<ssize_t>(65536));
    CHECK_OK(WriteFrame(fast, PingRequest(40)));
    ReadPong(fast, 40);  // A partial large frame cannot hold the Reactor.
    ::close(incomplete);
    ::close(fast);
    server.Stop();
    CheckDrained(server);
  }
  {
    RpcServer server;
    CHECK_OK(server.SetHandler(Echo));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(fd, PingRequest(41)));
    CHECK_EQ(::shutdown(fd, SHUT_WR), 0);
    ReadPong(fd, 41);  // The peer may half-close its request direction.
    ::close(fd);
    server.Stop();
    CheckDrained(server);
  }
  {
    std::mutex gate;
    std::condition_variable cv;
    bool release = false;
    std::atomic<int> entered{0};
    RpcServer server;
    CHECK_OK(server.SetHandlerPool(1, 1));
    CHECK_OK(server.SetHandler([&](const std::string& req, std::string* resp) {
      ++entered;
      std::unique_lock<std::mutex> lock(gate);
      cv.wait(lock, [&] { return release; });
      return Echo(req, resp);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int first = Connect(server.BoundPort());
    int second = Connect(server.BoundPort());
    int third = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(first, PingRequest(1)));
    CHECK(Wait([&] { return entered == 1; }));
    CHECK_OK(WriteFrame(second, PingRequest(2)));
    CHECK(Wait([&] { return server.GetStats().queued_tasks == 1; }));
    CHECK_OK(WriteFrame(third, PingRequest(3)));
    CHECK(Wait([&] { return server.GetStats().rejected_queue == 1; }));
    CHECK_EQ(entered.load(), 1);
    {
      std::lock_guard<std::mutex> lock(gate);
      release = true;
    }
    cv.notify_all();
    ReadPong(first, 1);
    ReadPong(second, 2);
    ::close(first); ::close(second); ::close(third);
    server.Stop();
    CheckDrained(server);
  }
  {
    std::mutex gate;
    std::condition_variable cv;
    bool release = false;
    std::atomic<int> entered{0};
    RpcServer server;
    CHECK_OK(server.SetHandler([&](const std::string& req, std::string* resp) {
      ++entered;
      std::unique_lock<std::mutex> lock(gate);
      cv.wait(lock, [&] { return release; });
      return Echo(req, resp);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(fd, PingRequest(20)));
    CHECK_OK(WriteFrame(fd, PingRequest(21)));
    CHECK(Wait([&] { return entered == 1; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    CHECK_EQ(entered.load(), 1);
    {
      std::lock_guard<std::mutex> lock(gate);
      release = true;
    }
    cv.notify_all();
    ReadPong(fd, 20);
    ReadPong(fd, 21);
    CHECK_EQ(entered.load(), 2);
    ::close(fd);
    server.Stop();
    CheckDrained(server);
  }
  {
    RpcServer server;
    CHECK_OK(server.SetResponseBudget(4096));
    CHECK_OK(server.SetHandler([](const std::string& req,
                                  std::string* resp) {
      RpcHeader header;
      std::string body;
      Status s = DecodePayload(req, &header, &body);
      if (!s.ok()) return s;
      header.type = MsgType::kPong;
      return EncodePayload(header, std::string(3000, 'x'), resp);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(fd, PingRequest(30)));
    CHECK(Wait([&] { return server.GetStats().rejected_response_budget == 1; }));
    std::string response;
    CHECK(!ReadFrame(fd, &response).ok());
    ::close(fd);
    server.Stop();
    CheckDrained(server);
  }
  {
    std::mutex gate;
    std::condition_variable cv;
    bool release = false;
    std::atomic<int> entered{0};
    RpcServer server;
    CHECK_OK(server.SetHandlerPool(1, 2));
    CHECK_OK(server.SetRequestTimeout(std::chrono::milliseconds(120)));
    CHECK_OK(server.SetHandler([&](const std::string& req, std::string* resp) {
      ++entered;
      RpcHeader header;
      std::string body;
      CHECK_OK(DecodePayload(req, &header, &body));
      if (header.request_id == 10) {
        std::unique_lock<std::mutex> lock(gate);
        cv.wait(lock, [&] { return release; });
      }
      return Echo(req, resp);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int old_fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(old_fd, PingRequest(10)));
    CHECK(Wait([&] { return entered == 1; }));
    ::close(old_fd);
    CHECK(Wait([&] { return server.ActiveConnections() == 0; }));
    int new_fd = Connect(server.BoundPort());
    CHECK_OK(WriteFrame(new_fd, PingRequest(11)));
    {
      std::lock_guard<std::mutex> lock(gate);
      release = true;
    }
    cv.notify_all();
    ReadPong(new_fd, 11);
    ::close(new_fd);
    server.Stop();
    CheckDrained(server);
  }
  CHECK_EQ(OpenFds(), initial_fds);
  return minikv::test::Report("test_rpc_reactor");
}
