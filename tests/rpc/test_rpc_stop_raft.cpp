#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <thread>

#include "cluster/kv_rpc.h"
#include "raft/node.h"
#include "raft/transport.h"
#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"
#include "tests/testharness.h"

namespace {
using namespace minikv;
using namespace minikv::rpc;
using namespace minikv::raft;

class BlockingTransport : public RaftTransport {
 public:
  RaftNode* follower = nullptr;
  std::atomic<bool> block{false};
  std::atomic<bool> entered{false};
  std::atomic<bool> release{false};

  Status SendRequestVote(NodeId, const RaftRequestVoteReq& req,
                         RaftRequestVoteResp* resp) override {
    *resp = follower->OnRequestVote(req);
    return Status::OK();
  }
  Status SendAppendEntries(NodeId, const RaftAppendEntriesReq& req,
                           RaftAppendEntriesResp* resp) override {
    if (block.load()) {
      entered = true;
      while (!release.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      }
    }
    *resp = follower->OnAppendEntries(req);
    return Status::OK();
  }
  Status SendInstallSnapshot(NodeId, const RaftInstallSnapshotReq& req,
                             RaftInstallSnapshotResp* resp) override {
    *resp = follower->OnInstallSnapshot(req);
    return Status::OK();
  }
};

class UnusedDB : public DB {
 public:
  Status Put(const WriteOptions&, const Slice&, const Slice&) override {
    return Status::IOError("unexpected DB Put");
  }
  Status Delete(const WriteOptions&, const Slice&) override {
    return Status::IOError("unexpected DB Delete");
  }
  Status Get(const ReadOptions&, const Slice&, std::string*) override {
    return Status::IOError("unexpected DB Get");
  }
  Status Close() override {
    return Status::OK();
  }
};

template <typename Predicate>
bool WaitUntil(Predicate predicate) {
  auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!predicate() && std::chrono::steady_clock::now() < until) {
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  return predicate();
}
}  // 命名空间

int main() {
  using namespace minikv;
  using namespace minikv::rpc;
  using namespace minikv::raft;
  BlockingTransport transport;
  RaftConfig leader_config;
  leader_config.id = 1;
  leader_config.peers = {2};
  RaftConfig follower_config;
  follower_config.id = 2;
  follower_config.peers = {1};
  RaftNode leader(leader_config, &transport);
  RaftNode follower(follower_config, &transport);
  transport.follower = &follower;
  leader.SetElectionDeadlineForTest(100);
  leader.Tick(100);
  CHECK(leader.role() == Role::kLeader);

  UnusedDB db;
  cluster::RaftKvRpcService service(&leader, &db);
  RpcServer server;
  std::atomic<int> handler_calls{0};
  CHECK_OK(server.SetContextHandler([&](const std::string& req,
                                        std::string* response,
                                        const RpcRequestContext& context) {
    ++handler_calls;
    return service.Handle(req, response, &context);
  }));
  CHECK_OK(server.Start("127.0.0.1", 0));
  transport.block = true;
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(fd >= 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(server.BoundPort());
  CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  std::string body, payload;
  CHECK_OK(EncodeKvPutReq(KvPutReq{"raft-stop", "accepted-proposal"}, &body));
  RpcHeader header;
  header.type = MsgType::kKvPutReq;
  CHECK_OK(EncodePayload(header, body, &payload));
  CHECK_OK(WriteFrame(fd, payload));
  CHECK(WaitUntil([&] { return transport.entered.load(); }));
  std::atomic<bool> stop_returned{false};
  std::thread stopper([&] {
    server.Stop();
    stop_returned = true;
  });
  CHECK(WaitUntil([&] { return !server.Running(); }));
  CHECK(!stop_returned.load());
  CHECK_EQ(server.GetStats().active_handlers, size_t(1));
  transport.release = true;
  stopper.join();
  CHECK(stop_returned.load());
  CHECK_EQ(handler_calls.load(), 1);
  CHECK(leader.commit_index() >= 1);
  auto stats = server.GetStats();
  CHECK_EQ(stats.completed_requests, uint64_t(1));
  CHECK_EQ(stats.responses_sent, uint64_t(0));
  CHECK_EQ(stats.active_connections, size_t(0));
  CHECK_EQ(stats.active_workers, size_t(0));
  CHECK_EQ(stats.active_handlers, size_t(0));
  CHECK_EQ(stats.active_contexts, size_t(0));
  CHECK_EQ(stats.payload_bytes_in_use, size_t(0));
  ::close(fd);
  return minikv::test::Report("test_rpc_stop_raft");
}
