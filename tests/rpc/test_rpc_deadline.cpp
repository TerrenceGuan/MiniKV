#include "rpc/client.h"
#include "rpc/codec.h"
#include "tests/testharness.h"

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  int listener = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(listener >= 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  CHECK(::bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  CHECK(::listen(listener, 1) == 0);
  socklen_t len = sizeof(addr);
  CHECK(::getsockname(listener, reinterpret_cast<sockaddr*>(&addr), &len) == 0);

  RpcHeader header;
  header.type = MsgType::kPing;
  header.request_id = 19;
  std::string payload, body;
  CHECK_OK(EncodePing(Ping{"deadline"}, &body));
  CHECK_OK(EncodePayload(header, body, &payload));

  std::atomic<int> requests{0};
  std::thread peer([&] {
    int fd = ::accept(listener, nullptr, nullptr);
    CHECK(fd >= 0);
    std::string request;
    CHECK_OK(ReadFrame(fd, &request));
    ++requests;
    // Progress arrives before a per-recv timeout, but the total call expires.
    const std::string slow("\x20\x00\x00\x00", 4);
    for (char ch : slow) {
      if (::send(fd, &ch, 1, MSG_NOSIGNAL) != 1) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(80));
    }
    ::close(fd);
  });

  RpcClientOptions options;
  options.call_timeout = std::chrono::milliseconds(180);
  RpcClient client(options);
  CHECK_OK(client.Connect("127.0.0.1", ntohs(addr.sin_port)));
  const auto start = std::chrono::steady_clock::now();
  std::string response;
  Status s = client.Call(payload, &response);
  const auto elapsed = std::chrono::steady_clock::now() - start;
  CHECK(!s.ok());
  CHECK(client.LastOutcome() == RpcCallOutcome::kUnknown);
  CHECK(elapsed >= std::chrono::milliseconds(150));
  CHECK(elapsed < std::chrono::seconds(1));
  CHECK_EQ(requests.load(), 1);
  peer.join();
  ::close(listener);

  RpcClient unreachable(options);
  CHECK(!unreachable.Connect("127.0.0.1", ntohs(addr.sin_port)).ok());
  CHECK(unreachable.LastOutcome() == RpcCallOutcome::kNotSent);
  return minikv::test::Report("test_rpc_deadline");
}
