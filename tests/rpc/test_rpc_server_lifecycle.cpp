#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <thread>

#include "rpc/server.h"
#include "tests/testharness.h"

namespace {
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
}  // 命名空间

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  RpcServer server;
  server.SetHandler([](const std::string& req, std::string* resp) {
    *resp = req;
    return Status::OK();
  });
  CHECK_OK(server.SetMaxConnections(2));
  CHECK_OK(server.Start("127.0.0.1", 0));
  int a = Connect(server.BoundPort());
  int b = Connect(server.BoundPort());
  const auto start = std::chrono::steady_clock::now();
  while (server.ActiveConnections() != 2 &&
         std::chrono::steady_clock::now() - start < std::chrono::seconds(2)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  CHECK_EQ(server.ActiveConnections(), size_t(2));
  int rejected = Connect(server.BoundPort());
  char ch = 1;
  CHECK(::send(rejected, &ch, 1, MSG_NOSIGNAL) == 1);
  ssize_t result = ::recv(rejected, &ch, 1, 0);
  CHECK(result == 0 || (result < 0 && errno == ECONNRESET));
  CHECK_EQ(server.ActiveConnections(), size_t(2));
  ::close(rejected);
  CHECK_EQ(server.GetStats().rejected_capacity, uint64_t(1));
  CHECK_EQ(server.GetStats().rejected_worker_start, uint64_t(0));
  CHECK_EQ(server.GetStats().peak_active_connections, size_t(2));
  ::close(a);
  while (server.ActiveConnections() != 1 &&
         std::chrono::steady_clock::now() - start < std::chrono::seconds(2)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  CHECK_EQ(server.ActiveConnections(), size_t(1));
  int c = Connect(server.BoundPort());
  CHECK(::send(c, &ch, 1, MSG_NOSIGNAL) == 1);  // 长度字段只发送了一部分
  const auto stop_start = std::chrono::steady_clock::now();
  server.Stop();
  CHECK(std::chrono::steady_clock::now() - stop_start <
        std::chrono::seconds(2));
  CHECK_EQ(server.ActiveConnections(), size_t(0));
  CHECK(server.GetStats().accepted_connections >= uint64_t(2));
  ::close(b);
  ::close(c);

  RpcServer deadlines;
  deadlines.SetHandler([](const std::string& req, std::string* resp) {
    *resp = req;
    return Status::OK();
  });
  CHECK_OK(deadlines.SetTimeouts(std::chrono::milliseconds(120),
                                 std::chrono::milliseconds(120)));
  CHECK_OK(deadlines.Start("127.0.0.1", 0));
  for (bool partial : {false, true}) {
    int fd = Connect(deadlines.BoundPort());
    if (partial) {
      CHECK(::send(fd, &ch, 1, MSG_NOSIGNAL) == 1);
    }
    timeval timeout{1, 0};
    CHECK(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout,
                       sizeof(timeout)) == 0);
    CHECK_EQ(::recv(fd, &ch, 1, 0), static_cast<ssize_t>(0));
    ::close(fd);
  }
  deadlines.Stop();
  return minikv::test::Report("test_rpc_server_lifecycle");
}
