#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "engine/db_impl.h"
#include "minikv/db.h"

namespace fs = std::filesystem;
namespace {
std::atomic<uint64_t> wal_fsyncs{0};

bool IsWalFd(int fd) {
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

double Percentile(const std::vector<double>& sorted, double p) {
  if (sorted.empty()) {
    return 0;
  }
  const size_t index =
      static_cast<size_t>(std::ceil(p * static_cast<double>(sorted.size()))) -
      1;
  return sorted[std::min(index, sorted.size() - 1)];
}
}  // 命名空间

extern "C" int __real_fsync(int fd);
extern "C" int __wrap_fsync(int fd) {
  if (IsWalFd(fd)) {
    ++wal_fsyncs;
  }
  return __real_fsync(fd);
}

int main(int argc, char** argv) {
  if (argc != 5) {
    std::cerr << "usage: minikv_group_commit_bench mode threads ops_per_thread "
                 "wait_us\n";
    return 2;
  }
  const std::string mode = argv[1];
  const int threads = std::atoi(argv[2]);
  const int ops = std::atoi(argv[3]);
  const int wait_us = std::atoi(argv[4]);
  if ((mode != "single" && mode != "group") || threads < 1 || threads > 128 ||
      ops < 1 || wait_us < 0) {
    std::cerr << "invalid arguments\n";
    return 2;
  }

  const char* tmp_mode = std::getenv("MINIKV_BENCH_USE_TMP");
  const std::string root = (tmp_mode != nullptr && std::string(tmp_mode) == "1")
                               ? "/tmp/minikv_group_commit_bench"
                               : "testdata";
  fs::create_directories(root);
  const std::string dir =
      root + "/bench_gc_" + mode + "_t" + std::to_string(threads);
  fs::remove_all(dir);
  minikv::Options options;
  options.sync = true;
  options.disable_auto_compaction = true;
  options.write_buffer_size = 64 * 1024 * 1024;
  options.enable_group_commit = (mode == "group");
  options.group_commit_max_writers = 8;
  options.group_commit_max_bytes = 64 * 1024;
  options.group_commit_wait_us = wait_us;
  minikv::DB* db = nullptr;
  auto status = minikv::DB::Open(options, dir, &db);
  if (!status.ok()) {
    std::cerr << status.ToString() << "\n";
    return 1;
  }

  std::vector<std::vector<double>> samples(static_cast<size_t>(threads));
  std::vector<std::thread> workers;
  std::atomic<int> ready{0};
  std::atomic<bool> go{false};
  std::atomic<int> failed{0};
  const std::string value(128, 'v');
  wal_fsyncs = 0;
  for (int t = 0; t < threads; ++t) {
    workers.emplace_back([&, t] {
      auto& local = samples[static_cast<size_t>(t)];
      local.reserve(static_cast<size_t>(ops));
      ++ready;
      while (!go.load()) {
        std::this_thread::yield();
      }
      for (int i = 0; i < ops; ++i) {
        const std::string key =
            "key-" + std::to_string(t) + "-" + std::to_string(i);
        const auto begin = std::chrono::steady_clock::now();
        const auto s = db->Put({}, key, value);
        const auto end = std::chrono::steady_clock::now();
        if (!s.ok()) {
          ++failed;
          break;
        }
        local.push_back(
            std::chrono::duration<double, std::micro>(end - begin).count());
      }
    });
  }
  while (ready.load() != threads) {
    std::this_thread::yield();
  }
  const std::clock_t cpu_begin = std::clock();
  const auto begin = std::chrono::steady_clock::now();
  go = true;
  for (auto& worker : workers) {
    worker.join();
  }
  const auto end = std::chrono::steady_clock::now();
  const std::clock_t cpu_end = std::clock();
  const uint64_t fsyncs = wal_fsyncs.load();
  const auto groups = static_cast<minikv::DBImpl*>(db)->GroupStatsForTest();
  const auto close_begin = std::chrono::steady_clock::now();
  status = db->Close();
  const auto close_end = std::chrono::steady_clock::now();
  delete db;
  if (failed.load() != 0 || !status.ok()) {
    std::cerr << "writes failed=" << failed << " close=" << status.ToString()
              << "\n";
    return 1;
  }

  std::vector<double> latencies;
  for (auto& local : samples) {
    latencies.insert(latencies.end(), local.begin(), local.end());
  }
  std::sort(latencies.begin(), latencies.end());
  const double elapsed_ms =
      std::chrono::duration<double, std::milli>(end - begin).count();
  const double cpu_ms =
      1000.0 * static_cast<double>(cpu_end - cpu_begin) / CLOCKS_PER_SEC;
  const uint64_t wal_bytes = fs::file_size(dir + "/000001.log");
  const double ops_s = 1000.0 * latencies.size() / elapsed_ms;
  minikv::DB* reopened = nullptr;
  const auto recovery_begin = std::chrono::steady_clock::now();
  const auto recovery_status = minikv::DB::Open(options, dir, &reopened);
  const auto recovery_end = std::chrono::steady_clock::now();
  if (!recovery_status.ok()) {
    std::cerr << "reopen failed: " << recovery_status.ToString() << "\n";
    return 1;
  }
  const double recovery_ms =
      std::chrono::duration<double, std::milli>(recovery_end - recovery_begin)
          .count();
  const double close_ms =
      std::chrono::duration<double, std::milli>(close_end - close_begin)
          .count();
  const auto reopen_close = reopened->Close();
  delete reopened;
  if (!reopen_close.ok()) {
    std::cerr << "reopen close failed: " << reopen_close.ToString() << "\n";
    return 1;
  }
  std::cout << mode << "," << threads << "," << ops << "," << wait_us << ","
            << latencies.size() << "," << elapsed_ms << "," << cpu_ms << ","
            << ops_s << "," << Percentile(latencies, 0.50) << ","
            << Percentile(latencies, 0.95) << "," << Percentile(latencies, 0.99)
            << "," << fsyncs << "," << wal_bytes << ","
            << (fsyncs == 0 ? 0.0
                            : static_cast<double>(latencies.size()) / fsyncs)
            << "," << groups.groups << "," << groups.max_writers << ","
            << groups.deadline_seals << "," << close_ms << "," << recovery_ms
            << "\n";
  return 0;
}
