#include <dirent.h>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <thread>
#include <vector>

#include "rpc/client.h"
#include "rpc/codec.h"
#include "rpc/server.h"

namespace {
using Clock = std::chrono::steady_clock;

double P99(std::vector<double>* samples) {
  if (samples->empty()) {
    return 0;
  }
  std::sort(samples->begin(), samples->end());
  return (*samples)[std::min(samples->size() - 1,
                             static_cast<size_t>(0.99 * samples->size()))];
}

int CountEntries(const char* path) {
  DIR* directory = opendir(path);
  if (!directory) {
    return -1;
  }
  int count = -2;  // 跳过当前目录和上级目录项
  while (readdir(directory)) {
    ++count;
  }
  closedir(directory);
  return count;
}

struct Result {
  bool slow = false;
  std::vector<double> latencies;
  int failures = 0;
};
}  // 命名空间

int main(int argc, char** argv) {
  const int duration_ms = argc > 1 ? std::atoi(argv[1]) : 3000;
  const int slow_ms = argc > 2 ? std::atoi(argv[2]) : 5;
  const int slow_threads = argc > 3 ? std::atoi(argv[3]) : 8;
  const int handler_threads = argc > 4 ? std::atoi(argv[4]) : 4;
  if (duration_ms < 1000 || slow_ms <= 0 || slow_threads < 0 ||
      slow_threads > 32 || handler_threads <= 0) {
    return 2;
  }
  minikv::rpc::RpcServer server;
  auto status = server.SetHandlerPool(handler_threads, 128);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 2;
  }
  server.SetContextHandler([&](const std::string& request,
                               std::string* response,
                               const minikv::rpc::RpcRequestContext& context) {
    minikv::rpc::RpcHeader header;
    std::string body;
    auto status = minikv::rpc::DecodePayload(request, &header, &body);
    if (!status.ok()) {
      return status;
    }
    minikv::rpc::Ping ping;
    status = minikv::rpc::DecodePing(body, &ping);
    if (!status.ok()) {
      return status;
    }
    if (ping.nonce == "slow") {
      std::this_thread::sleep_for(std::chrono::milliseconds(slow_ms));
    }
    if (context.Cancelled()) {
      return minikv::Status::IOError("cancelled");
    }
    header.type = minikv::rpc::MsgType::kPong;
    status = minikv::rpc::EncodePong(minikv::rpc::Pong{ping.nonce}, &body);
    return status.ok() ? minikv::rpc::EncodePayload(header, body, response)
                       : status;
  });
  status = server.Start("127.0.0.1", 0);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }

  constexpr int kThreads = 32;
  std::vector<Result> results(kThreads);
  std::vector<std::thread> workers;
  std::mutex gate;
  std::condition_variable cv;
  int ready = 0;
  bool go = false;
  Clock::time_point stop_at;
  rusage before_usage{};
  int fds_at_start = 0, threads_at_start = 0;
  for (int index = 0; index < kThreads; ++index) {
    results[index].slow = index < slow_threads;
    workers.emplace_back([&, index] {
      minikv::rpc::RpcClientOptions options;
      options.enable_v2 = false;
      options.call_timeout = std::chrono::seconds(10);
      minikv::rpc::RpcClient client(options);
      auto connect_status = client.Connect("127.0.0.1", server.BoundPort(),
                                           Clock::now() + options.call_timeout);
      const bool connected = connect_status.ok();
      if (!connected) {
        ++results[index].failures;
      }
      {
        std::unique_lock<std::mutex> lock(gate);
        ++ready;
        cv.notify_all();
        cv.wait(lock, [&] { return go; });
      }
      if (!connected) {
        return;
      }
      uint64_t sequence = 0;
      while (Clock::now() < stop_at) {
        minikv::rpc::RpcHeader header;
        header.type = minikv::rpc::MsgType::kPing;
        header.request_id =
            (static_cast<uint64_t>(index + 1) << 32) | ++sequence;
        std::string body, request, response;
        const std::string nonce = results[index].slow ? "slow" : "fast";
        auto call_status =
            minikv::rpc::EncodePing(minikv::rpc::Ping{nonce}, &body);
        if (call_status.ok()) {
          call_status = minikv::rpc::EncodePayload(header, body, &request);
        }
        const auto begin = Clock::now();
        if (call_status.ok()) {
          call_status =
              client.Call(request, &response, begin + options.call_timeout);
        }
        if (call_status.ok()) {
          minikv::rpc::RpcHeader reply;
          call_status = minikv::rpc::DecodePayload(response, &reply, &body);
          if (call_status.ok() && (reply.type != minikv::rpc::MsgType::kPong ||
                                   reply.request_id != header.request_id)) {
            call_status = minikv::Status::Corruption("wrong response");
          }
          minikv::rpc::Pong pong;
          if (call_status.ok()) {
            call_status = minikv::rpc::DecodePong(body, &pong);
          }
          if (call_status.ok() && pong.nonce != nonce) {
            call_status = minikv::Status::Corruption("wrong Pong nonce");
          }
        }
        if (call_status.ok()) {
          results[index].latencies.push_back(
              std::chrono::duration<double, std::micro>(Clock::now() - begin)
                  .count());
        } else {
          ++results[index].failures;
        }
      }
    });
  }
  {
    std::unique_lock<std::mutex> lock(gate);
    cv.wait(lock, [&] { return ready == kThreads; });
    fds_at_start = CountEntries("/proc/self/fd");
    threads_at_start = CountEntries("/proc/self/task");
    getrusage(RUSAGE_SELF, &before_usage);
    stop_at = Clock::now() + std::chrono::milliseconds(duration_ms);
    go = true;
  }
  cv.notify_all();
  for (auto& worker : workers) {
    worker.join();
  }
  const auto stats = server.GetStats();
  server.Stop();
  const auto after = server.GetStats();
  std::vector<double> fast, slow;
  int failures = 0;
  size_t min_fast_ops = static_cast<size_t>(-1);
  size_t max_fast_ops = 0;
  for (auto& result : results) {
    failures += result.failures;
    if (!result.slow) {
      min_fast_ops = std::min(min_fast_ops, result.latencies.size());
      max_fast_ops = std::max(max_fast_ops, result.latencies.size());
    }
    auto& target = result.slow ? slow : fast;
    target.insert(target.end(), result.latencies.begin(),
                  result.latencies.end());
  }
  if (slow_threads == kThreads) {
    min_fast_ops = 0;
  }
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  const auto cpu_ms = [](const rusage& r) {
    return 1000.0 * (r.ru_utime.tv_sec + r.ru_stime.tv_sec) +
           (r.ru_utime.tv_usec + r.ru_stime.tv_usec) / 1000.0;
  };
  std::cout << "fast_ops,slow_ops,fast_ops_s,slow_ops_s,fast_p99_us,"
               "slow_p99_us,failures,peak_queue,workers,peak_rss_kb,"
               "min_fast_ops,max_fast_ops,cpu_ms,fds_at_start,"
               "threads_at_start,peak_connections,"
               "active_after_stop\n";
  std::cout << fast.size() << ',' << slow.size() << ','
            << 1000.0 * fast.size() / duration_ms << ','
            << 1000.0 * slow.size() / duration_ms << ',' << P99(&fast) << ','
            << P99(&slow) << ',' << failures << ',' << stats.peak_queued_tasks
            << ',' << stats.active_workers << ',' << usage.ru_maxrss << ','
            << min_fast_ops << ',' << max_fast_ops << ','
            << cpu_ms(usage) - cpu_ms(before_usage) << ',' << fds_at_start
            << ',' << threads_at_start << ',' << stats.peak_active_connections
            << ',' << after.active_connections << '\n';
  return failures == 0 && after.active_workers == 0 ? 0 : 1;
}
