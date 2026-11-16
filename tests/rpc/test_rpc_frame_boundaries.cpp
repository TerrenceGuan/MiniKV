#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <string>

#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

namespace {

int Connect(uint16_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(fd >= 0);
  timeval timeout{2, 0};
  CHECK(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) ==
        0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  CHECK(::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) == 1);
  CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  return fd;
}

void SendAll(int fd, const std::string& data) {
  size_t sent = 0;
  while (sent < data.size()) {
    ssize_t n =
        ::send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
    CHECK(n > 0);
    sent += static_cast<size_t>(n);
  }
}

void ExpectClosed(int fd) {
  char byte;
  CHECK_EQ(::recv(fd, &byte, 1, 0), static_cast<ssize_t>(0));
  ::close(fd);
}

}  // 命名空间

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  std::atomic<int> called{0};
  RpcServer server;
  server.SetHandler([&](const std::string& req, std::string* resp) {
    ++called;
    RpcHeader header;
    std::string body;
    Status s = DecodePayload(req, &header, &body);
    if (!s.ok()) {
      return s;
    }
    header.type = MsgType::kPong;
    return EncodePayload(header, body, resp);
  });
  CHECK_OK(server.Start("127.0.0.1", 0));

  RpcHeader header;
  header.type = MsgType::kPing;
  header.request_id = 77;
  std::string body;
  CHECK_OK(EncodePing(Ping{"split"}, &body));
  std::string payload, frame;
  CHECK_OK(EncodePayload(header, body, &payload));
  CHECK_OK(EncodeFrame(payload, &frame));

  // TCP 写入边界不是帧边界；一次写入可以包含两帧。
  {
    int fd = Connect(server.BoundPort());
    for (size_t i = 0; i < frame.size(); ++i) {
      SendAll(fd, frame.substr(i, 1));
    }
    std::string response;
    CHECK_OK(ReadFrame(fd, &response));
    RpcHeader decoded;
    CHECK_OK(DecodePayload(response, &decoded, &body));
    CHECK_EQ(decoded.request_id, static_cast<uint64_t>(77));
    CHECK(decoded.type == MsgType::kPong);
    SendAll(fd, frame + frame);
    CHECK_OK(ReadFrame(fd, &response));
    CHECK_OK(ReadFrame(fd, &response));
    CHECK_EQ(called.load(), 3);
    ::close(fd);
  }

  for (size_t cut : {size_t(1), size_t(3), size_t(12), frame.size() - 1}) {
    int fd = Connect(server.BoundPort());
    SendAll(fd, frame.substr(0, cut));
    ::shutdown(fd, SHUT_WR);
    ExpectClosed(fd);
    CHECK_EQ(called.load(), 3);
  }

  for (std::string bad : {
           std::string("\x01\x00\x00\x01", 4),  // 超过 16 MiB 上限 1 字节
           std::string("\x0f\x00\x00\x00", 4),  // 短于 RPC 消息头
           [&] {
             std::string x = frame;
             x[4] ^= 0x7f;
             return x;
           }(),
           [&] {
             std::string x = frame;
             x[8] = 2;
             return x;
           }(),
           [&] {
             std::string x = frame;
             x[10] = 99;
             return x;
           }(),
       }) {
    int fd = Connect(server.BoundPort());
    SendAll(fd, bad);
    ::shutdown(fd, SHUT_WR);
    ExpectClosed(fd);
    CHECK_EQ(called.load(), 3);
  }

  std::string trailing_payload;
  CHECK_OK(EncodePayload(header, body + "!", &trailing_payload));
  std::string trailing_frame;
  CHECK_OK(EncodeFrame(trailing_payload, &trailing_frame));
  int trailing_fd = Connect(server.BoundPort());
  SendAll(trailing_fd, trailing_frame);
  ::shutdown(trailing_fd, SHUT_WR);
  ExpectClosed(trailing_fd);
  CHECK_EQ(called.load(), 3);

  Ping trailing;
  CHECK(!DecodePing(std::string("\x01\x00\x00\x00x!", 6), &trailing).ok());
  CHECK_OK(EncodePayload(
      header, std::string(kRpcMaxPayload - kRpcHeaderSize, 'x'), &payload));
  CHECK_EQ(payload.size(), kRpcMaxPayload);
  CHECK(!EncodePayload(header,
                       std::string(kRpcMaxPayload - kRpcHeaderSize + 1, 'x'),
                       &payload)
             .ok());
  server.Stop();
  return minikv::test::Report("test_rpc_frame_boundaries");
}
