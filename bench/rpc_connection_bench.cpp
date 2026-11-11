#include "cluster/kv_rpc.h"
#include "rpc/client.h"
#include "rpc/codec.h"

#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;

double CpuMs() {
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  return 1000.0 * (usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) +
         (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000.0;
}

double Quantile(const std::vector<double>& sorted, double q) {
  const size_t index = static_cast<size_t>(std::ceil(q * sorted.size())) - 1;
  return sorted[std::min(index, sorted.size() - 1)];
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 9 && argc != 10) {
    std::cerr << "usage: rpc_connection_bench host port v1|v2 fresh|reuse "
                 "threads value_bytes min_ops_per_thread key [duration_ms]\n";
    return 2;
  }
  const std::string protocol = argv[3], mode = argv[4];
  const int threads = std::atoi(argv[5]);
  const size_t value_bytes = std::strtoull(argv[6], nullptr, 10);
  const int ops_per_thread = std::atoi(argv[7]);
  const int duration_ms = argc == 10 ? std::atoi(argv[9]) : 0;
  if ((protocol != "v1" && protocol != "v2") ||
      (mode != "fresh" && mode != "reuse") || threads <= 0 ||
      threads > 128 || value_bytes == 0 || ops_per_thread <= 0 ||
      duration_ms < 0)
    return 2;
  const uint16_t port = static_cast<uint16_t>(std::atoi(argv[2]));
  minikv::rpc::RpcClientOptions options;
  options.enable_v2 = protocol == "v2";
  options.call_timeout = std::chrono::seconds(10);
  const std::string expected(value_bytes, 'v');
  minikv::cluster::RemoteClusterClient seed(argv[1], port);
  minikv::Status status = seed.Put(argv[8], expected);
  if (!status.ok()) {
    std::cerr << "seed Put: " << status.ToString() << '\n';
    return 1;
  }
  std::string check;
  for (int i = 0; i < 5; ++i) {
    status = seed.Get(argv[8], &check);
    if (!status.ok() || check != expected) {
      std::cerr << "seed Get failed\n";
      return 1;
    }
  }
  std::string request_body;
  status = minikv::rpc::EncodeKvGetReq(minikv::rpc::KvGetReq{argv[8]},
                                       &request_body);
  if (!status.ok()) return 1;

  std::mutex barrier_mu, error_mu;
  std::condition_variable barrier_cv;
  int ready = 0;
  bool go = false;
  Clock::time_point stop_at;
  std::atomic<int> failures{0}, setup_failures{0};
  std::string first_error;
  std::vector<std::vector<double>> samples(static_cast<size_t>(threads));
  std::vector<std::thread> workers;
  workers.reserve(threads);
  for (int worker = 0; worker < threads; ++worker) {
    workers.emplace_back([&, worker] {
      minikv::rpc::RpcClient client(options);
      bool connected = false;
      if (mode == "reuse") {
        const minikv::Status setup_status =
            client.Connect(argv[1], port, Clock::now() + options.call_timeout);
        connected = setup_status.ok();
        if (!connected) ++setup_failures;
      }
      {
        std::unique_lock<std::mutex> lock(barrier_mu);
        ++ready;
        barrier_cv.notify_all();
        barrier_cv.wait(lock, [&] { return go; });
      }
      auto& local = samples[static_cast<size_t>(worker)];
      local.reserve(ops_per_thread);
      for (int op = 0; op < ops_per_thread ||
                       (duration_ms > 0 && Clock::now() < stop_at); ++op) {
        const auto begin = Clock::now();
        const auto deadline = begin + options.call_timeout;
        minikv::Status call_status = minikv::Status::OK();
        if (!connected) {
          call_status = client.Connect(argv[1], port, deadline);
          connected = call_status.ok();
        }
        std::string request, response, body;
        minikv::rpc::RpcHeader header;
        header.type = minikv::rpc::MsgType::kKvGetReq;
        header.request_id = (static_cast<uint64_t>(worker + 1) << 32) |
                            static_cast<uint32_t>(op + 1);
        if (call_status.ok())
          call_status = minikv::rpc::EncodeLogicalPayload(
              header, request_body, &request);
        if (call_status.ok()) call_status = client.Call(request, &response, deadline);
        if (call_status.ok()) {
          minikv::rpc::RpcHeader reply;
          call_status = minikv::rpc::DecodePayload(response, &reply, &body);
          if (call_status.ok() &&
              (reply.type != minikv::rpc::MsgType::kKvGetResp ||
               reply.request_id != header.request_id))
            call_status = minikv::Status::Corruption("wrong Get response");
          minikv::rpc::KvGetResp get;
          if (call_status.ok()) call_status = minikv::rpc::DecodeKvGetResp(body, &get);
          if (call_status.ok() && (get.code != 0 || get.value != expected))
            call_status = minikv::Status::Corruption("Get value mismatch");
        }
        if (!call_status.ok()) {
          ++failures;
          std::lock_guard<std::mutex> lock(error_mu);
          if (first_error.empty()) first_error = call_status.ToString();
          client.Close();
          connected = false;
        }
        if (mode == "fresh") {
          client.Close();
          connected = false;
        }
        local.push_back(std::chrono::duration<double, std::micro>(
                            Clock::now() - begin).count());
      }
    });
  }
  {
    std::unique_lock<std::mutex> lock(barrier_mu);
    barrier_cv.wait(lock, [&] { return ready == threads; });
  }
  const double cpu_before = CpuMs();
  const auto wall_before = Clock::now();
  {
    std::lock_guard<std::mutex> lock(barrier_mu);
    stop_at = wall_before + std::chrono::milliseconds(duration_ms);
    go = true;
  }
  barrier_cv.notify_all();
  for (auto& worker : workers) worker.join();
  const double wall_ms =
      std::chrono::duration<double, std::milli>(Clock::now() - wall_before).count();
  const double cpu_ms = CpuMs() - cpu_before;
  std::vector<double> merged;
  for (auto& local : samples)
    merged.insert(merged.end(), local.begin(), local.end());
  std::sort(merged.begin(), merged.end());
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  std::cout << protocol << ',' << mode << ',' << threads << ',' << value_bytes
            << ',' << merged.size() << ',' << failures.load() << ','
            << setup_failures.load() << ',' << wall_ms << ','
            << (merged.size() * 1000.0 / wall_ms) << ','
            << Quantile(merged, 0.50) << ',' << Quantile(merged, 0.95) << ','
            << Quantile(merged, 0.99) << ',' << cpu_ms << ',' << usage.ru_maxrss
            << '\n';
  if (!first_error.empty()) std::cerr << "first failure: " << first_error << '\n';
  return failures.load() == 0 && setup_failures.load() == 0 ? 0 : 1;
}
