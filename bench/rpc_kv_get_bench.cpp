#include <sys/resource.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

#include "cluster/kv_rpc.h"

namespace {
double CpuMs() {
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  return 1000.0 * (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) +
         (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000.0;
}
double Quantile(const std::vector<double>& sorted, double q) {
  if (sorted.empty()) {
    return 0;
  }
  const size_t index = static_cast<size_t>(std::ceil(q * sorted.size())) - 1;
  return sorted[std::min(index, sorted.size() - 1)];
}
}  // 命名空间

int main(int argc, char** argv) {
  if (argc != 7) {
    std::cerr
        << "usage: rpc_kv_get_bench host port v1|v2 value_bytes ops key\n";
    return 2;
  }
  const size_t value_bytes = std::strtoull(argv[4], nullptr, 10);
  const int ops = std::atoi(argv[5]);
  if (ops <= 0 || value_bytes == 0) {
    return 2;
  }
  minikv::rpc::RpcClientOptions options;
  options.enable_v2 = std::string(argv[3]) == "v2";
  options.call_timeout = std::chrono::seconds(10);
  minikv::cluster::RemoteClusterClient client(
      argv[1], static_cast<uint16_t>(std::atoi(argv[2])), options);
  const std::string value(value_bytes, 'v');
  minikv::Status s = client.Put(argv[6], value);
  if (!s.ok()) {
    std::cerr << "seed Put: " << s.ToString() << '\n';
    return 1;
  }
  std::string received;
  for (int i = 0; i < 10; ++i) {
    s = client.Get(argv[6], &received);
    if (!s.ok() || received != value) {
      std::cerr << "warmup Get failed\n";
      return 1;
    }
  }
  std::vector<double> samples;
  samples.reserve(ops);
  int failures = 0;
  const double cpu_start = CpuMs();
  const auto wall_start = std::chrono::steady_clock::now();
  for (int i = 0; i < ops; ++i) {
    const auto begin = std::chrono::steady_clock::now();
    s = client.Get(argv[6], &received);
    const auto end = std::chrono::steady_clock::now();
    if (!s.ok() || received != value) {
      ++failures;
    }
    samples.push_back(
        std::chrono::duration<double, std::micro>(end - begin).count());
  }
  const auto wall_end = std::chrono::steady_clock::now();
  const double cpu_ms = CpuMs() - cpu_start;
  const double wall_ms =
      std::chrono::duration<double, std::milli>(wall_end - wall_start).count();
  std::sort(samples.begin(), samples.end());
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  std::cout << argv[3] << ',' << value_bytes << ',' << ops << ',' << failures
            << ',' << wall_ms << ',' << (ops * 1000.0 / wall_ms) << ','
            << Quantile(samples, 0.50) << ',' << Quantile(samples, 0.95) << ','
            << Quantile(samples, 0.99) << ',' << cpu_ms << ','
            << usage.ru_maxrss << '\n';
  return failures == 0 ? 0 : 1;
}
