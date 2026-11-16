#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace minikv {
namespace rpc {

// 帧： [len:u32 LE][payload]
// payload 布局：[magic:u32][version:u16][type:u16][request_id:u64][body...]
constexpr uint32_t kRpcMagic = 0x314b564d;  // 小端格式的 'MVK1'
constexpr uint16_t kRpcVersion = 1;
constexpr uint16_t kRpcVersion2 = 2;
constexpr size_t kRpcHeaderSize = 4 + 2 + 2 + 8;  // 消息头长度为 16 字节
constexpr size_t kRpcMaxPayload = 16 * 1024 * 1024;
constexpr size_t kRpcMaxLogicalBody = 64 * 1024 * 1024;
constexpr size_t kRpcMaxLogicalPayload = kRpcHeaderSize + kRpcMaxLogicalBody;
constexpr size_t kRpcFragmentData = 1024 * 1024;

enum class MsgType : uint16_t {
  kPing = 1,
  kPong = 2,

  kKvPutReq = 10,
  kKvPutResp = 11,
  kKvGetReq = 12,
  kKvGetResp = 13,
  kKvDeleteReq = 14,
  kKvDeleteResp = 15,

  // Raft 协议消息 协议消息
  kRaftRequestVoteReq = 20,
  kRaftRequestVoteResp = 21,
  kRaftAppendEntriesReq = 22,
  kRaftAppendEntriesResp = 23,
  kRaftInstallSnapshotReq = 24,
  kRaftInstallSnapshotResp = 25,
  kHello = 30,
  kHelloAck = 31,
  kFragment = 32,
};

struct RpcHeader {
  uint32_t magic = kRpcMagic;
  uint16_t version = kRpcVersion;
  MsgType type = MsgType::kPing;
  uint64_t request_id = 0;
};

struct Ping {
  std::string nonce;
};

struct Pong {
  std::string nonce;
};

struct KvPutReq {
  std::string key;
  std::string value;
};

struct KvPutResp {
  int32_t code = 0;  // 0 为成功
  std::string message;
};

struct KvGetReq {
  std::string key;
};

struct KvGetResp {
  int32_t code = 0;  // 0 为成功，1 为未找到
  std::string value;
  std::string message;
};

struct KvDeleteReq {
  std::string key;
};

struct KvDeleteResp {
  int32_t code = 0;
  std::string message;
};

struct RaftRequestVoteReq {
  uint64_t term = 0;
  uint64_t candidate_id = 0;
  uint64_t last_log_index = 0;
  uint64_t last_log_term = 0;
};

struct RaftRequestVoteResp {
  uint64_t term = 0;
  uint8_t vote_granted = 0;
};

struct RaftLogEntry {
  uint64_t term = 0;
  std::string command;
};

struct RaftAppendEntriesReq {
  uint64_t term = 0;
  uint64_t leader_id = 0;
  uint64_t prev_log_index = 0;
  uint64_t prev_log_term = 0;
  uint64_t leader_commit = 0;
  std::vector<RaftLogEntry> entries;
};

struct RaftAppendEntriesResp {
  uint64_t term = 0;
  uint8_t success = 0;
};

struct RaftInstallSnapshotReq {
  uint64_t term = 0;
  uint64_t leader_id = 0;
  uint64_t last_included_index = 0;
  uint64_t last_included_term = 0;
  std::string data;
};

struct RaftInstallSnapshotResp {
  uint64_t term = 0;
  uint8_t success = 0;
};

}  // 命名空间 rpc
}  // 命名空间 minikv
