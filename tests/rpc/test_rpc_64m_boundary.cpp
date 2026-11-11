#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

#include <atomic>
#include <chrono>

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  std::atomic<int> calls{0};
  RpcServer server;
  CHECK_OK(server.SetRequestTimeout(std::chrono::seconds(60)));
  CHECK_OK(server.SetContextHandler([&](const std::string& request,
                                        std::string* response,
                                        const RpcRequestContext& context) {
    ++calls;
    CHECK_EQ(request.size(), kRpcMaxLogicalPayload);
    CHECK_EQ(context.PayloadBytes(), kRpcMaxLogicalPayload);
    CHECK(server.GetStats().payload_bytes_in_use >= kRpcMaxLogicalPayload);
    CHECK_EQ(request[kRpcHeaderSize + 4], 'a');
    CHECK_EQ(request.back(), 'a');
    RpcHeader header;
    std::string ignored, body;
    Status s = DecodePayload(request.substr(0, kRpcHeaderSize),
                             &header, &ignored);
    if (!s.ok()) return s;
    header.type = MsgType::kPong;
    s = EncodePong(Pong{"64MiB"}, &body);
    return s.ok() ? EncodePayload(header, body, response) : s;
  }));
  CHECK_OK(server.Start("127.0.0.1", 0));

  RpcClientOptions options;
  options.enable_v2 = true;
  options.call_timeout = std::chrono::seconds(30);
  RpcClient client(options);
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::seconds(30);
  CHECK_OK(client.Connect("127.0.0.1", server.BoundPort(), deadline));
  std::string body, request, response;
  CHECK_OK(EncodePing(Ping{std::string(kRpcMaxLogicalBody - 4, 'a')}, &body));
  CHECK_EQ(body.size(), kRpcMaxLogicalBody);
  RpcHeader header;
  header.type = MsgType::kPing;
  header.request_id = 64;
  CHECK_OK(EncodeLogicalPayload(header, body, &request));
  CHECK_EQ(request.size(), kRpcMaxLogicalPayload);
  CHECK_OK(client.Call(request, &response, deadline));
  RpcHeader reply;
  CHECK_OK(DecodePayload(response, &reply, &body));
  Pong pong;
  CHECK_OK(DecodePong(body, &pong));
  CHECK_EQ(pong.nonce, std::string("64MiB"));
  CHECK_EQ(calls.load(), 1);
  CHECK(!EncodeLogicalPayload(header,
      std::string(kRpcMaxLogicalBody + 1, 'b'), &response).ok());
  client.Close();
  server.Stop();
  CHECK_EQ(server.GetStats().reassembly_bytes_in_use, size_t(0));
  CHECK_EQ(server.GetStats().payload_bytes_in_use, size_t(0));
  return minikv::test::Report("test_rpc_64m_boundary");
}
