#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>

#include "minikv/db.h"

namespace fs = std::filesystem;
namespace {
std::atomic<uint64_t> wal_syncs{0};

bool IsWal(int fd) {
  char name[64];
  std::snprintf(name, sizeof(name), "/proc/self/fd/%d", fd);
  char path[4096];
  const ssize_t n = ::readlink(name, path, sizeof(path) - 1);
  if (n < 4) {
    return false;
  }
  path[n] = '\0';
  return std::string(path).compare(static_cast<size_t>(n) - 4, 4, ".log") == 0;
}

double Millis(std::chrono::steady_clock::time_point start,
              std::chrono::steady_clock::time_point end) {
  return std::chrono::duration<double, std::milli>(end - start).count();
}
}  // 命名空间

extern "C" int __real_fsync(int fd);
extern "C" int __wrap_fsync(int fd) {
  if (IsWal(fd)) {
    ++wal_syncs;
  }
  return __real_fsync(fd);
}

int main(int argc, char** argv) {
  if (argc != 5) {
    std::cerr << "usage: wal_recovery_scale_bench sync|close count rep dir\n";
    return 2;
  }
  const std::string mode = argv[1];
  const int count = std::atoi(argv[2]);
  const int rep = std::atoi(argv[3]);
  const std::string dir = argv[4];
  if ((mode != "sync" && mode != "close") || count <= 0 || rep <= 0) {
    std::cerr << "invalid arguments\n";
    return 2;
  }
  fs::remove_all(dir);
  minikv::Options options;
  options.sync = (mode == "sync");
  options.disable_auto_compaction = true;
  options.write_buffer_size = 64 * 1024 * 1024;
  minikv::DB* db = nullptr;
  auto s = minikv::DB::Open(options, dir, &db);
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    return 1;
  }
  wal_syncs = 0;  // 不计入初始空 WAL 的准备工作。
  const std::string value(128, 'v');
  const auto write_start = std::chrono::steady_clock::now();
  for (int i = 0; i < count; ++i) {
    s = db->Put({}, "key-" + std::to_string(i), value);
    if (!s.ok()) {
      std::cerr << s.ToString() << '\n';
      return 1;
    }
  }
  const auto write_end = std::chrono::steady_clock::now();
  const uint64_t write_syncs = wal_syncs;
  const auto close_start = std::chrono::steady_clock::now();
  s = db->Close();
  const auto close_end = std::chrono::steady_clock::now();
  const uint64_t total_syncs = wal_syncs;
  delete db;
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    return 1;
  }
  const uint64_t wal_bytes = fs::file_size(dir + "/000001.log");
  const auto recovery_start = std::chrono::steady_clock::now();
  s = minikv::DB::Open(options, dir, &db);
  const auto recovery_end = std::chrono::steady_clock::now();
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    return 1;
  }
  // 在恢复计时区间之外校验所有已确认的键。
  for (int i = 0; i < count; ++i) {
    std::string actual;
    s = db->Get({}, "key-" + std::to_string(i), &actual);
    if (!s.ok() || actual != value) {
      std::cerr << "recovery mismatch at " << i << ": " << s.ToString() << '\n';
      return 1;
    }
  }
  s = db->Close();
  delete db;
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    return 1;
  }
  std::cout << rep << ',' << mode << ',' << count << ',' << wal_bytes << ','
            << Millis(write_start, write_end) << ','
            << Millis(close_start, close_end) << ','
            << Millis(recovery_start, recovery_end) << ',' << write_syncs << ','
            << total_syncs << ',' << count << '\n';
  return 0;
}
