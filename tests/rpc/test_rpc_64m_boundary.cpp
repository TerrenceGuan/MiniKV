#include <sys/resource.h>

#include <atomic>
#include <chrono>

#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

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
    RpcHeader header;
    std::string ignored, body;
    Status s =
        DecodePayload(request.substr(0, kRpcHeaderSize), &header, &ignored);
    if (!s.ok()) {
      return s;
    }
    header.type = MsgType::kPong;
    if (header.request_id == 64) {
      CHECK_EQ(request.size(), kRpcMaxLogicalPayload);
      CHECK_EQ(context.PayloadBytes(), kRpcMaxLogicalPayload);
      CHECK(server.GetStats().payload_bytes_in_use >= kRpcMaxLogicalPayload);
      CHECK_EQ(request[kRpcHeaderSize + 4], 'a');
      CHECK_EQ(request.back(), 'a');
      s = EncodePong(Pong{"64MiB"}, &body);
      return s.ok() ? EncodePayload(header, body, response) : s;
    }
    CHECK_EQ(header.request_id, uint64_t(65));
    s = EncodePong(Pong{std::string(kRpcMaxLogicalBody - 4, 'z')}, &body);
    if (!s.ok()) {
      return s;
    }
    CHECK_EQ(body.size(), kRpcMaxLogicalBody);
    return EncodeLogicalPayload(header, body, response);
  }));
  CHECK_OK(server.Start("127.0.0.1", 0));

  RpcClientOptions options;
  options.enable_v2 = true;
  options.call_timeout = std::chrono::seconds(30);
  RpcClient client(options);
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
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
  header.request_id = 65;
  CHECK_OK(EncodePing(Ping{"large-response"}, &body));
  CHECK_OK(EncodePayload(header, body, &request));
  CHECK_OK(client.Call(request, &response, deadline));
  CHECK_EQ(response.size(), kRpcMaxLogicalPayload);
  CHECK_OK(DecodePayload(response, &reply, &body));
  CHECK_EQ(reply.request_id, uint64_t(65));
  CHECK_EQ(body.size(), kRpcMaxLogicalBody);
  CHECK_OK(DecodePong(body, &pong));
  CHECK_EQ(pong.nonce.size(), kRpcMaxLogicalBody - 4);
  CHECK_EQ(pong.nonce.front(), 'z');
  CHECK_EQ(pong.nonce.back(), 'z');
  CHECK_EQ(calls.load(), 2);
  CHECK(!EncodeLogicalPayload(header, std::string(kRpcMaxLogicalBody + 1, 'b'),
                              &response)
             .ok());
  client.Close();
  server.Stop();
  CHECK_EQ(server.GetStats().reassembly_bytes_in_use, size_t(0));
  CHECK_EQ(server.GetStats().payload_bytes_in_use, size_t(0));
  rusage usage{};
  CHECK_EQ(::getrusage(RUSAGE_SELF, &usage), 0);
  minikv::test::Log("  request+response process peak_rss_kb=" +
                    std::to_string(usage.ru_maxrss));
  return minikv::test::Report("test_rpc_64m_boundary");
}
