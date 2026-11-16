#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <thread>

#include "cluster/kv_rpc.h"
#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

namespace {
using namespace minikv;
using namespace minikv::rpc;

int Listener(uint16_t* port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  CHECK(fd >= 0);
  CHECK(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  CHECK(::listen(fd, 4) == 0);
  socklen_t n = sizeof(addr);
  CHECK(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &n) == 0);
  *port = ntohs(addr.sin_port);
  return fd;
}

bool ReplyPong(int fd) {
  std::string request, body, response;
  RpcHeader header;
  if (!ReadFrame(fd, &request).ok() ||
      !DecodePayload(request, &header, &body).ok() ||
      header.type != MsgType::kPing) {
    return false;
  }
  header.type = MsgType::kPong;
  return EncodePayload(header, body, &response).ok() &&
         WriteFrame(fd, response).ok();
}
}  // 命名空间

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  {
    std::atomic<int> calls{0};
    RpcServer server;
    CHECK_OK(server.SetContextHandler([&](const std::string& request,
                                          std::string* response,
                                          const RpcRequestContext&) {
      ++calls;
      RpcHeader header;
      std::string body;
      Status s = DecodePayload(request, &header, &body);
      if (!s.ok()) {
        return s;
      }
      header.type = MsgType::kPong;
      return EncodePayload(header, body, response);
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    RpcClientOptions options;
    options.enable_v2 = true;
    RpcClient client(options);
    CHECK_OK(client.Connect("127.0.0.1", server.BoundPort()));
    CHECK(client.NegotiatedV2());
    std::string echoed;
    CHECK_OK(client.CallPing("business", &echoed));
    CHECK_EQ(echoed, std::string("business"));
    CHECK_EQ(calls.load(), 1);
    client.Close();
    RpcClient old_client;
    CHECK_OK(old_client.Connect("127.0.0.1", server.BoundPort()));
    CHECK_OK(old_client.CallPing("v1-client", &echoed));
    CHECK_EQ(echoed, std::string("v1-client"));
    CHECK_EQ(calls.load(), 2);
    old_client.Close();
    server.Stop();
  }
  {
    uint16_t port = 0;
    int listener = Listener(&port);
    std::atomic<int> accepted{0};
    std::atomic<bool> old_ok{true};
    std::thread old([&] {
      for (int i = 0; i < 2; ++i) {
        int fd = ::accept(listener, nullptr, nullptr);
        ++accepted;
        if (fd < 0 || !ReplyPong(fd)) {
          old_ok = false;
        }
        if (fd >= 0) {
          ::close(fd);
        }
      }
    });
    RpcClientOptions options;
    options.enable_v2 = true;
    RpcClient client(options);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    CHECK_OK(client.Connect("127.0.0.1", port, deadline));
    CHECK(!client.NegotiatedV2());
    std::string echoed;
    CHECK_OK(client.CallPing("old-node", &echoed));
    CHECK_EQ(echoed, std::string("old-node"));
    std::string large_body, large_request, ignored;
    CHECK_OK(EncodePing(Ping{std::string(20 * 1024 * 1024, 'x')}, &large_body));
    RpcHeader large_header;
    CHECK_OK(EncodeLogicalPayload(large_header, large_body, &large_request));
    CHECK(!client.Call(large_request, &ignored, deadline).ok());
    CHECK(client.LastOutcome() == RpcCallOutcome::kNotSent);
    client.Close();
    old.join();
    CHECK(old_ok.load());
    CHECK_EQ(accepted.load(), 2);
    ::close(listener);
  }
  {
    uint16_t port = 0;
    int listener = Listener(&port);
    std::atomic<int> accepted{0};
    std::thread broken([&] {
      int fd = ::accept(listener, nullptr, nullptr);
      ++accepted;
      ::close(listener);
      if (fd >= 0) {
        ::close(fd);
      }
    });
    RpcClientOptions options;
    options.enable_v2 = true;
    RpcClient client(options);
    CHECK(!client.Connect("127.0.0.1", port).ok());
    CHECK(client.LastResult().outcome == RpcCallOutcome::kNotSent);
    CHECK(client.LastResult().reason == RpcFailureReason::kConnect ||
          client.LastResult().reason == RpcFailureReason::kReceive);
    broken.join();
    CHECK_EQ(accepted.load(), 1);
  }
  {
    uint16_t port = 0;
    int listener = Listener(&port);
    std::atomic<int> business_seen{0};
    std::thread delayed([&] {
      int fd = ::accept(listener, nullptr, nullptr);
      std::string request, body, response;
      RpcHeader h;
      if (fd >= 0 && ReadFrame(fd, &request).ok() &&
          DecodePayload(request, &h, &body).ok()) {
        h.type = MsgType::kPong;
        EncodePong(Pong{"MiniKV/v2/available"}, &body).ok();
        EncodePayload(h, body, &response).ok();
        std::this_thread::sleep_for(std::chrono::milliseconds(80));
        WriteFrame(fd, response).ok();
        if (ReadFrame(fd, &request).ok() &&
            DecodePayload(request, &h, &body).ok() &&
            h.type == MsgType::kHello) {
          h.type = MsgType::kHelloAck;
          h.version = kRpcVersion2;
          EncodePayload(h, std::string(1, '\x02'), &response).ok();
          std::this_thread::sleep_for(std::chrono::milliseconds(40));
          WriteFrame(fd, response).ok();
          if (ReadFrame(fd, &request).ok() &&
              DecodePayload(request, &h, &body).ok() &&
              h.type == MsgType::kKvPutReq) {
            ++business_seen;
            h.type = MsgType::kKvPutResp;
            EncodeKvPutResp(KvPutResp{}, &body).ok();
            EncodePayload(h, body, &response).ok();
            std::this_thread::sleep_for(std::chrono::milliseconds(250));
            WriteFrame(fd, response).ok();
          }
        }
      }
      if (fd >= 0) {
        ::close(fd);
      }
    });
    RpcClientOptions options;
    options.enable_v2 = true;
    options.connect_attempts = 1;
    options.call_timeout = std::chrono::milliseconds(300);
    cluster::RemoteClusterClient remote("127.0.0.1", port, options);
    RpcCallResult result;
    CHECK(!remote.Put("deadline", "value", &result).ok());
    CHECK(result.outcome == RpcCallOutcome::kUnknown);
    CHECK(result.reason == RpcFailureReason::kDeadline);
    delayed.join();
    CHECK_EQ(business_seen.load(), 1);
    ::close(listener);
  }
  return minikv::test::Report("test_rpc_hello");
}
