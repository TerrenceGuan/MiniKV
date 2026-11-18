#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <sys/resource.h>

#include "engine/db_impl.h"
#include "minikv/db.h"

namespace {

using Clock = std::chrono::steady_clock;
constexpr int kThreads = 4;
constexpr int kKeys = 1000;
constexpr int kValueBytes = 128;

struct Sample {
  std::vector<uint32_t> get_us;
  std::vector<uint32_t> write_us;
  uint64_t get_failures = 0;
  uint64_t write_failures = 0;
};

uint64_t CpuMicros() {
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  return static_cast<uint64_t>(usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) *
             1000000 +
         usage.ru_utime.tv_usec + usage.ru_stime.tv_usec;
}

size_t PeakRssKiB() {
  std::ifstream input("/proc/self/status");
  std::string line;
  while (std::getline(input, line)) {
    if (line.rfind("VmHWM:", 0) == 0) {
      size_t value = 0;
      std::istringstream(line.substr(6)) >> value;
      return value;
    }
  }
  return 0;
}

uint32_t Percentile(std::vector<uint32_t>& values, size_t numerator) {
  if (values.empty()) return 0;
  std::sort(values.begin(), values.end());
  return values[(values.size() - 1) * numerator / 100];
}

std::string Key(int i) { return "k" + std::to_string(i); }

std::string Value(int i) {
  std::string value = "v" + std::to_string(i) + ":";
  value.resize(kValueBytes, 'x');
  return value;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc != 5) {
    std::cerr << "usage: minikv_mixed_rw_bench read_percent buffer_bytes "
                 "seconds db_dir\n";
    return 2;
  }
  const int read_percent = std::stoi(argv[1]);
  const size_t buffer_bytes = std::stoull(argv[2]);
  const int seconds = std::stoi(argv[3]);
  const std::string db_dir = argv[4];
  if ((read_percent != 90 && read_percent != 50) ||
      (buffer_bytes != 8192 && buffer_bytes != 65536) || seconds < 1 ||
      seconds > 60) return 2;

  minikv::Options options;
  options.create_if_missing = true;
  // The runner creates a fresh empty directory with mktemp before opening it.
  options.error_if_exists = false;
  options.sync = false;
  options.enable_group_commit = false;
  options.write_buffer_size = buffer_bytes;
  minikv::DB* db = nullptr;
  auto status = minikv::DB::Open(options, db_dir, &db);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }
  for (int i = 0; i < kKeys; ++i) {
    status = db->Put({}, Key(i), Value(i));
    if (!status.ok()) {
      std::cerr << status.ToString() << '\n';
      db->Close().ok();
      delete db;
      return 1;
    }
  }
  auto* impl = static_cast<minikv::DBImpl*>(db);
  impl->WaitForBackgroundForTest();
  std::atomic<uint64_t> flushes{0}, compactions{0};
  impl->SetBackgroundHookForTest([&](const char* point) {
    if (std::strcmp(point, "flush_manifest_installed") == 0) ++flushes;
    if (std::strcmp(point, "compaction_manifest_installed") == 0)
      ++compactions;
  });

  Sample samples[kThreads];
  std::atomic<bool> go{false};
  std::atomic<size_t> max_waiting_writers{0};
  std::vector<std::thread> workers;
  workers.reserve(kThreads);
  const auto duration = std::chrono::seconds(seconds);
  Clock::time_point deadline;
  for (int t = 0; t < kThreads; ++t) {
    workers.emplace_back([&, t] {
      while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
      uint32_t rng = 0x9e3779b9u ^ static_cast<uint32_t>(t + 1);
      size_t iteration = 0;
      std::string actual;
      while (Clock::now() < deadline) {
        rng ^= rng << 13;
        rng ^= rng >> 17;
        rng ^= rng << 5;
        const int key_index = static_cast<int>(rng % kKeys);
        // 37 is coprime to 100: each 100 operations has the exact requested
        // ratio, spread through the window instead of one read/write burst.
        const bool read = ((iteration++ * 37) % 100) <
                          static_cast<size_t>(read_percent);
        const auto start = Clock::now();
        const auto s = read ? db->Get({}, Key(key_index), &actual)
                            : db->Put({}, Key(key_index), Value(key_index));
        const auto end = Clock::now();
        const auto us = static_cast<uint32_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(end - start)
                .count());
        if (read) {
          if (!s.ok() || actual != Value(key_index)) ++samples[t].get_failures;
          samples[t].get_us.push_back(us);
        } else {
          if (!s.ok()) ++samples[t].write_failures;
          samples[t].write_us.push_back(us);
        }
      }
    });
  }
  const auto begin = Clock::now();
  const uint64_t cpu_begin = CpuMicros();
  deadline = begin + duration;
  go.store(true, std::memory_order_release);
  while (Clock::now() < deadline) {
    const size_t waiting = impl->WaitingWritersForTest();
    size_t prior = max_waiting_writers.load();
    while (waiting > prior && !max_waiting_writers.compare_exchange_weak(
                                  prior, waiting)) {}
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  for (auto& worker : workers) worker.join();
  const auto end = Clock::now();
  const uint64_t cpu_us = CpuMicros() - cpu_begin;
  impl->WaitForBackgroundForTest();
  const size_t peak_rss_kib = PeakRssKiB();

  std::vector<uint32_t> get_us, write_us;
  uint64_t get_failures = 0, write_failures = 0;
  for (auto& sample : samples) {
    get_us.insert(get_us.end(), sample.get_us.begin(), sample.get_us.end());
    write_us.insert(write_us.end(), sample.write_us.begin(), sample.write_us.end());
    get_failures += sample.get_failures;
    write_failures += sample.write_failures;
  }
  const auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
                              end - begin).count();
  std::cout << "read_percent,buffer_bytes,threads,keys,value_bytes,sync,"
               "group_commit,elapsed_us,get_ops,write_ops,get_ops_per_s,"
               "write_ops_per_s,get_p50_us,get_p99_us,write_p50_us,"
               "write_p99_us,get_failures,write_failures,flushes,compactions,"
               "cpu_us,peak_rss_kib,max_waiting_writers\n"
            << read_percent << ',' << buffer_bytes << ',' << kThreads << ','
            << kKeys << ',' << kValueBytes << ",false,false," << elapsed_us
            << ',' << get_us.size() << ',' << write_us.size() << ','
            << get_us.size() * 1000000 / elapsed_us << ','
            << write_us.size() * 1000000 / elapsed_us << ','
            << Percentile(get_us, 50) << ',' << Percentile(get_us, 99) << ','
            << Percentile(write_us, 50) << ',' << Percentile(write_us, 99)
            << ',' << get_failures << ',' << write_failures << ','
            << flushes.load() << ',' << compactions.load() << ',' << cpu_us
            << ',' << peak_rss_kib << ',' << max_waiting_writers.load() << '\n';
  status = db->Close();
  delete db;
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }
  return get_failures == 0 && write_failures == 0 ? 0 : 1;
}
