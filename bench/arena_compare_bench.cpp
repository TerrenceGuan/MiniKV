#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "engine/arena.h"

namespace {

using Clock = std::chrono::steady_clock;

long long Micros(Clock::time_point a, Clock::time_point b) {
  return std::chrono::duration_cast<std::chrono::microseconds>(b - a).count();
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

}  // namespace

int main(int argc, char** argv) {
  if (argc != 3 || (std::string(argv[1]) != "arena" &&
                    std::string(argv[1]) != "new_delete")) {
    std::cerr << "usage: minikv_arena_compare_bench arena|new_delete count\n";
    return 2;
  }
  const std::string mode = argv[1];
  const size_t count = std::stoull(argv[2]);
  if (count == 0 || count > 10000000) return 2;
  constexpr size_t sizes[] = {32, 64, 128, 512, 2048};
  std::vector<char*> pointers;
  pointers.reserve(count);
  auto arena = std::make_unique<minikv::Arena>();
  size_t requested = 0;
  const auto begin = Clock::now();
  for (size_t i = 0; i < count; ++i) {
    const size_t bytes = sizes[i % 5];
    char* p = mode == "arena" ? arena->AllocateAligned(bytes)
                               : new char[bytes];
    std::memset(p, static_cast<int>(i & 255), bytes);
    pointers.push_back(p);
    requested += bytes;
  }
  const auto allocated = Clock::now();
  const size_t peak_kib = PeakRssKiB();
  const size_t arena_bytes = mode == "arena" ? arena->MemoryUsage() : 0;
  if (mode == "arena") {
    arena.reset();
  } else {
    for (char* p : pointers) delete[] p;
  }
  const auto released = Clock::now();
  std::cout << "mode,count,requested_bytes,arena_usage_bytes,alloc_us,release_us,"
               "total_us,peak_rss_kib\n"
            << mode << ',' << count << ',' << requested << ',' << arena_bytes
            << ',' << Micros(begin, allocated) << ',' << Micros(allocated, released)
            << ',' << Micros(begin, released) << ',' << peak_kib << '\n';
}
