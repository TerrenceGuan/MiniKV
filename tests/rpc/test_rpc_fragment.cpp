#include "cluster/kv_rpc.h"
#include "raft/tcp_transport.h"
#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <thread>

namespace {
using namespace minikv;
using namespace minikv::rpc;

template <typename P> bool WaitUntil(P predicate) {
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (!predicate() && std::chrono::steady_clock::now() < until)
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  return predicate();
}

std::string Payload(MsgType type, const std::string& body, uint64_t id = 7) {
  RpcHeader h;
  if (type == MsgType::kHello || type == MsgType::kHelloAck ||
      type == MsgType::kFragment) h.version = kRpcVersion2;
  h.type = type;
  h.request_id = id;
  std::string result;
  CHECK_OK(EncodeLogicalPayload(h, body, &result));
  return result;
}

int ConnectRaw(uint16_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(fd >= 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(port);
  CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  return fd;
}

int Listener(uint16_t* port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  CHECK(fd >= 0);
  CHECK(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  CHECK(::listen(fd, 2) == 0);
  socklen_t length = sizeof(addr);
  CHECK(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &length) == 0);
  *port = ntohs(addr.sin_port);
  return fd;
}

int NegotiatedRaw(uint16_t port) {
  int fd = ConnectRaw(port);
  std::string body, response;
  CHECK_OK(EncodePing(Ping{"MiniKV/v2/hello-probe"}, &body));
  CHECK_OK(WriteFrame(fd, Payload(MsgType::kPing, body)));
  CHECK_OK(ReadFrame(fd, &response));
  RpcHeader h;
  CHECK_OK(DecodePayload(response, &h, &body));
  Pong pong;
  CHECK_OK(DecodePong(body, &pong));
  CHECK_EQ(pong.nonce, std::string("MiniKV/v2/available"));
  CHECK_OK(WriteFrame(fd, Payload(MsgType::kHello, std::string(1, '\x02'))));
  CHECK_OK(ReadFrame(fd, &response));
  CHECK_OK(DecodePayload(response, &h, &body));
  CHECK(h.type == MsgType::kHelloAck);
  return fd;
}

void SendPart(int fd, const std::string& logical, uint32_t index) {
  std::string part;
  CHECK_OK(EncodeFragment(logical, 0, index, &part));
  CHECK_OK(WriteFrame(fd, part));
}

bool WaitClosed(int fd) {
  pollfd ready{fd, static_cast<short>(POLLIN | POLLHUP), 0};
  if (::poll(&ready, 1, 2000) <= 0) return false;
  char byte = 0;
  return ::recv(fd, &byte, 1, 0) <= 0;
}
}  // namespace

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  {
    std::atomic<int> ping_calls{0}, put_calls{0}, get_calls{0}, snapshot_calls{0};
    RpcServer server;
    CHECK_OK(server.SetContextHandler([&](const std::string& request,
                                          std::string* response,
                                          const RpcRequestContext& context) {
      RpcHeader h;
      std::string body, out;
      Status s = DecodePayload(request, &h, &body);
      if (!s.ok()) return s;
      if (h.type == MsgType::kPing) {
        ++ping_calls;
        h.type = MsgType::kPong;
        return EncodeLogicalPayload(h, body, response);
      }
      if (h.type == MsgType::kKvPutReq) {
        KvPutReq put;
        s = DecodeKvPutReq(body, &put);
        if (!s.ok()) return s;
        CHECK_EQ(put.value.size(), size_t(20 * 1024 * 1024));
        context.MarkBusinessStarted();
        ++put_calls;
        h.type = MsgType::kKvPutResp;
        s = EncodeKvPutResp(KvPutResp{}, &out);
      } else if (h.type == MsgType::kKvGetReq) {
        KvGetReq get;
        s = DecodeKvGetReq(body, &get);
        if (!s.ok()) return s;
        context.MarkBusinessStarted();
        ++get_calls;
        h.type = MsgType::kKvGetResp;
        KvGetResp result;
        result.value.assign(20 * 1024 * 1024, 'g');
        s = EncodeKvGetResp(result, &out);
      } else if (h.type == MsgType::kRaftInstallSnapshotReq) {
        RaftInstallSnapshotReq snapshot;
        s = DecodeRaftInstallSnapshotReq(body, &snapshot);
        if (!s.ok()) return s;
        CHECK_EQ(snapshot.data.size(), size_t(20 * 1024 * 1024));
        context.MarkBusinessStarted();
        ++snapshot_calls;
        h.type = MsgType::kRaftInstallSnapshotResp;
        s = EncodeRaftInstallSnapshotResp(RaftInstallSnapshotResp{1, 1}, &out);
      } else return Status::InvalidArgument("unexpected test request");
      return s.ok() ? EncodeLogicalPayload(h, out, response) : s;
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    RpcClientOptions options;
    options.enable_v2 = true;
    options.call_timeout = std::chrono::seconds(15);
    RpcClient client(options);
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(15);
    CHECK_OK(client.Connect("127.0.0.1", server.BoundPort(), deadline));
    std::string body, response;
    CHECK_OK(EncodePing(Ping{std::string(20 * 1024 * 1024, 'p')}, &body));
    CHECK_OK(client.Call(Payload(MsgType::kPing, body), &response, deadline));
    RpcHeader rh;
    CHECK_OK(DecodePayload(response, &rh, &body));
    Pong pong;
    CHECK_OK(DecodePong(body, &pong));
    CHECK_EQ(pong.nonce.size(), size_t(20 * 1024 * 1024));
    client.Close();
    cluster::RemoteClusterClient remote("127.0.0.1", server.BoundPort(), options);
    CHECK_OK(remote.Put("large", std::string(20 * 1024 * 1024, 'v')));
    std::string large_value;
    CHECK_OK(remote.Get("large", &large_value));
    CHECK_EQ(large_value.size(), size_t(20 * 1024 * 1024));
    raft::TcpRaftTransport transport(
        {{1, {"127.0.0.1", server.BoundPort()}}}, options);
    RaftInstallSnapshotReq snapshot;
    snapshot.data.assign(20 * 1024 * 1024, 's');
    RaftInstallSnapshotResp ack;
    CHECK_OK(transport.SendInstallSnapshot(1, snapshot, &ack));
    CHECK_EQ(ping_calls.load(), 1);
    CHECK_EQ(put_calls.load(), 1);
    CHECK_EQ(get_calls.load(), 1);
    CHECK_EQ(snapshot_calls.load(), 1);
    server.Stop();
    CHECK_EQ(server.GetStats().reassembly_bytes_in_use, size_t(0));
    CHECK_EQ(server.GetStats().payload_bytes_in_use, size_t(0));
  }
  {
    RpcServer server;
    std::atomic<int> calls{0};
    CHECK_OK(server.SetContextHandler([&](const std::string&, std::string*,
                                          const RpcRequestContext&) {
      ++calls;
      return Status::OK();
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    std::string body, valid;
    CHECK_OK(EncodePing(Ping{std::string(2 * 1024 * 1024, 'f')}, &body));
    CHECK_OK(EncodeFragment(Payload(MsgType::kPing, body), 0, 0, &valid));
    auto rejected = [&](std::string part) {
      int fd = NegotiatedRaw(server.BoundPort());
      CHECK_OK(WriteFrame(fd, part));
      CHECK(WaitClosed(fd));
      ::close(fd);
    };
    std::string bad = valid;
    bad.back() ^= 1;  // CRC mismatch.
    rejected(bad);
    CHECK_OK(EncodeFragment(Payload(MsgType::kPing, body), 1, 0, &bad));
    rejected(bad);  // Response-direction fragment sent as a request.
    bad = valid;
    bad[21] = 0;  // Wrong count.
    rejected(bad);
    bad = valid;
    bad[25] = 0;  // Wrong total length.
    rejected(bad);
    bad = valid;
    bad.push_back('x');  // Extra data after the declared slice.
    rejected(bad);
    bad = valid;
    // A peer can declare a logical payload one byte beyond the 64 MiB body
    // limit without sending the remaining fragments. Reject it immediately.
    bad[21] = 65;  // Fragment count for 64 MiB + header + 1 byte.
    bad[22] = bad[23] = bad[24] = 0;
    bad[25] = 17;  // Little-endian total: 64 MiB + 17 bytes.
    bad[26] = bad[27] = 0;
    bad[28] = 4;
    rejected(bad);
    CHECK_EQ(calls.load(), 0);
    server.Stop();
    CHECK_EQ(server.GetStats().reassembly_bytes_in_use, size_t(0));
  }
  {
    RpcServer server;
    std::atomic<int> calls{0};
    CHECK_OK(server.SetPayloadBudget(kRpcMaxPayload));
    CHECK_OK(server.SetContextHandler([&](const std::string&, std::string*,
                                          const RpcRequestContext&) {
      ++calls;
      return Status::OK();
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    std::string body;
    CHECK_OK(EncodePing(Ping{std::string(9 * 1024 * 1024, 'x')}, &body));
    const std::string logical = Payload(MsgType::kPing, body);
    int unnegotiated = ConnectRaw(server.BoundPort());
    SendPart(unnegotiated, logical, 0);
    CHECK(WaitUntil([&] { return server.ActiveConnections() == 0; }));
    ::close(unnegotiated);
    int first = NegotiatedRaw(server.BoundPort());
    SendPart(first, logical, 0);
    CHECK(WaitUntil([&] {
      return server.GetStats().reassembly_bytes_in_use == logical.size();
    }));
    int second = NegotiatedRaw(server.BoundPort());
    SendPart(second, logical, 0);
    CHECK(WaitUntil([&] { return server.GetStats().rejected_budget == 1; }));
    CHECK_EQ(calls.load(), 0);
    SendPart(first, logical, 2);  // Missing index 1.
    CHECK(WaitUntil([&] { return server.GetStats().reassembly_bytes_in_use == 0; }));
    int duplicate = NegotiatedRaw(server.BoundPort());
    SendPart(duplicate, logical, 0);
    CHECK(WaitUntil([&] {
      return server.GetStats().reassembly_bytes_in_use == logical.size();
    }));
    SendPart(duplicate, logical, 0);
    CHECK(WaitUntil([&] { return server.GetStats().reassembly_bytes_in_use == 0; }));
    int mixed = NegotiatedRaw(server.BoundPort());
    SendPart(mixed, logical, 0);
    CHECK(WaitUntil([&] {
      return server.GetStats().reassembly_bytes_in_use == logical.size();
    }));
    SendPart(mixed, Payload(MsgType::kPing, body, 8), 1);
    CHECK(WaitUntil([&] { return server.GetStats().reassembly_bytes_in_use == 0; }));
    int held = NegotiatedRaw(server.BoundPort());
    SendPart(held, logical, 0);
    CHECK(WaitUntil([&] {
      return server.GetStats().reassembly_bytes_in_use == logical.size();
    }));
    server.Stop();
    CHECK_EQ(server.GetStats().reassembly_bytes_in_use, size_t(0));
    CHECK_EQ(server.GetStats().active_workers, size_t(0));
    CHECK_EQ(calls.load(), 0);
    ::close(first);
    ::close(second);
    ::close(duplicate);
    ::close(mixed);
    ::close(held);
  }
  {
    RpcServer server;
    std::atomic<int> calls{0};
    CHECK_OK(server.SetRequestTimeout(std::chrono::milliseconds(80)));
    CHECK_OK(server.SetContextHandler([&](const std::string&, std::string*,
                                          const RpcRequestContext&) {
      ++calls;
      return Status::OK();
    }));
    CHECK_OK(server.Start("127.0.0.1", 0));
    int fd = NegotiatedRaw(server.BoundPort());
    std::string body;
    CHECK_OK(EncodePing(Ping{std::string(2 * 1024 * 1024, 't')}, &body));
    SendPart(fd, Payload(MsgType::kPing, body), 0);
    CHECK(WaitUntil([&] { return server.GetStats().timed_out_requests == 1; }));
    CHECK_EQ(server.GetStats().reassembly_bytes_in_use, size_t(0));
    CHECK_EQ(calls.load(), 0);
    server.Stop();
    ::close(fd);
  }
  {
    uint16_t port = 0;
    int listener = Listener(&port);
    std::thread bad_peer([&] {
      int fd = ::accept(listener, nullptr, nullptr);
      std::string request, body, response;
      RpcHeader h;
      if (fd >= 0 && ReadFrame(fd, &request).ok() &&
          DecodePayload(request, &h, &body).ok()) {
        h.type = MsgType::kPong;
        EncodePong(Pong{"MiniKV/v2/available"}, &body).ok();
        EncodePayload(h, body, &response).ok();
        WriteFrame(fd, response).ok();
        if (ReadFrame(fd, &request).ok() &&
            DecodePayload(request, &h, &body).ok()) {
          h.type = MsgType::kHelloAck;
          EncodePayload(h, std::string(1, '\x02'), &response).ok();
          WriteFrame(fd, response).ok();
          if (ReadFrame(fd, &request).ok() &&
              DecodePayload(request, &h, &body).ok()) {
            h.type = MsgType::kPong;
            std::string logical = Payload(h.type,
                std::string(2 * 1024 * 1024, 'r'), h.request_id);
            EncodeFragment(logical, 1, 1, &response).ok();
            WriteFrame(fd, response).ok();
          }
        }
      }
      if (fd >= 0) ::close(fd);
    });
    RpcClientOptions options;
    options.enable_v2 = true;
    RpcClient client(options);
    CHECK_OK(client.Connect("127.0.0.1", port));
    std::string body, response;
    CHECK_OK(EncodePing(Ping{"response-order"}, &body));
    CHECK(!client.Call(Payload(MsgType::kPing, body), &response).ok());
    CHECK(client.LastOutcome() == RpcCallOutcome::kUnknown);
    CHECK(client.LastResult().reason == RpcFailureReason::kProtocol);
    bad_peer.join();
    ::close(listener);
  }
  {
    RpcHeader header;
    std::string payload;
    CHECK_OK(EncodeLogicalPayload(header, std::string(kRpcMaxLogicalBody, 'b'), &payload));
    CHECK_EQ(payload.size(), kRpcMaxLogicalPayload);
    CHECK(!EncodeLogicalPayload(header, std::string(kRpcMaxLogicalBody + 1, 'b'),
                         &payload).ok());
    std::string fragment;
    CHECK_OK(EncodeFragment(Payload(MsgType::kPing, std::string(2 * 1024 * 1024, 'x')),
                            0, 0, &fragment));
    fragment.back() ^= 1;
    Fragment decoded;
    CHECK(DecodeFragment(fragment, &decoded).IsCorruption());
    CHECK_OK(EncodeFragment(Payload(MsgType::kPing,
        std::string(2 * 1024 * 1024, 'x')), 0, 0, &fragment));
    std::string bad = fragment;
    bad[16] = 2;  // Invalid direction.
    CHECK(DecodeFragment(bad, &decoded).IsCorruption());
    bad = fragment;
    bad[21] = 0;  // Wrong fragment count.
    CHECK(DecodeFragment(bad, &decoded).IsCorruption());
    bad = fragment;
    bad[25] = 0;  // Wrong total length.
    CHECK(DecodeFragment(bad, &decoded).IsCorruption());
    bad = fragment;
    bad.push_back('z');
    CHECK(DecodeFragment(bad, &decoded).IsCorruption());
    bad = fragment;
    bad.pop_back();
    CHECK(DecodeFragment(bad, &decoded).IsCorruption());
  }
  return minikv::test::Report("test_rpc_fragment");
}
