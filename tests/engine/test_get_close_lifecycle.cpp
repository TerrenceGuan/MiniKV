#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>

#include "engine/db_impl.h"
#include "minikv/db.h"
#include "tests/testharness.h"

namespace {

using namespace std::chrono_literals;

struct Gate {
  std::mutex mutex;
  std::condition_variable cv;
  bool entered = false;
  bool released = false;

  void Hold() {
    std::unique_lock<std::mutex> lock(mutex);
    entered = true;
    cv.notify_all();
    cv.wait_for(lock, 5s, [this] { return released; });
  }

  bool WaitEntered() {
    std::unique_lock<std::mutex> lock(mutex);
    return cv.wait_for(lock, 5s, [this] { return entered; });
  }

  void Release() {
    std::lock_guard<std::mutex> lock(mutex);
    released = true;
    cv.notify_all();
  }
};

template <typename Predicate>
bool WaitUntil(Predicate ready) {
  const auto end = std::chrono::steady_clock::now() + 5s;
  while (std::chrono::steady_clock::now() < end) {
    if (ready()) return true;
    std::this_thread::sleep_for(1ms);
  }
  return ready();
}

minikv::DB* OpenDb(const std::string& name, size_t buffer = 8192) {
  const std::string dir = "testdata/" + name;
  std::filesystem::remove_all(dir);
  minikv::Options options;
  options.create_if_missing = true;
  options.sync = false;
  options.write_buffer_size = buffer;
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  return db;
}

void TestRegisteredGetAndClose() {
  minikv::test::LogStep("registered Get completes; Close seals and drains");
  minikv::DB* db = OpenDb("get_close_registered");
  CHECK(db != nullptr);
  if (!db) return;
  CHECK_OK(db->Put({}, "key", "value"));
  auto* impl = static_cast<minikv::DBImpl*>(db);
  std::string missing_value;
  CHECK(db->Get({}, "missing", &missing_value).IsNotFound());
  CHECK_EQ(impl->ActiveGetsForTest(), 0u);
  Gate get_gate;
  impl->SetGetRegisteredHookForTest([&] { get_gate.Hold(); });

  minikv::Status read_status;
  std::string value;
  std::thread reader([&] { read_status = db->Get({}, "key", &value); });
  CHECK(get_gate.WaitEntered());
  CHECK_EQ(impl->ActiveGetsForTest(), 1u);

  std::atomic<bool> close_done{false};
  minikv::Status close_status;
  std::thread closer([&] {
    close_status = db->Close();
    close_done = true;
  });
  CHECK(WaitUntil([&] { return impl->GetAdmissionClosedForTest(); }));
  std::string rejected_value;
  const auto rejected = db->Get({}, "key", &rejected_value);
  CHECK(rejected.IsIOError());
  CHECK(!close_done.load());
  get_gate.Release();
  reader.join();
  closer.join();
  CHECK_OK(read_status);
  CHECK_EQ(value, std::string("value"));
  CHECK_OK(close_status);
  CHECK_EQ(impl->ActiveGetsForTest(), 0u);
  CHECK_OK(db->Close());
  delete db;
}

void TestAdmissionRace() {
  minikv::test::LogStep("Get admission races Close sealing");
  for (int i = 0; i < 20; ++i) {
    minikv::DB* db = OpenDb("get_close_race_" + std::to_string(i));
    if (!db) return;
    CHECK_OK_QUIET(db->Put({}, "key", "value"));
    std::atomic<bool> go{false};
    minikv::Status read_status, close_status;
    std::string value;
    std::thread reader([&] {
      while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
      read_status = db->Get({}, "key", &value);
    });
    std::thread closer([&] {
      while (!go.load(std::memory_order_acquire)) std::this_thread::yield();
      close_status = db->Close();
    });
    go.store(true, std::memory_order_release);
    reader.join();
    closer.join();
    CHECK_OK_QUIET(close_status);
    CHECK(read_status.ok() ||
          (read_status.IsIOError() &&
           read_status.message().find("closing") != std::string::npos));
    if (read_status.ok()) CHECK_EQ_QUIET(value, std::string("value"));
    CHECK_EQ(static_cast<minikv::DBImpl*>(db)->ActiveGetsForTest(), 0u);
    CHECK(db->Get({}, "key", &value).IsIOError());
    delete db;
  }
}

void TestFlushGetClose() {
  minikv::test::LogStep("lock-free Flush scan crosses Get and Close");
  minikv::DB* db = OpenDb("get_close_flush");
  if (!db) return;
  auto* impl = static_cast<minikv::DBImpl*>(db);
  Gate flush_gate;
  impl->SetBackgroundHookForTest([&](const char* point) {
    if (std::strcmp(point, "flush_scan_unlocked") == 0) flush_gate.Hold();
  });
  const std::string large_value(9000, 'x');
  CHECK_OK(db->Put({}, "old", large_value));
  CHECK_OK(db->Put({}, "new", "new-value"));
  CHECK(flush_gate.WaitEntered());

  std::string value;
  CHECK_OK(db->Get({}, "old", &value));
  CHECK_EQ_QUIET(value, large_value);
  CHECK_OK(db->Get({}, "new", &value));
  CHECK_EQ(value, std::string("new-value"));

  Gate get_gate;
  impl->SetGetRegisteredHookForTest([&] { get_gate.Hold(); });
  minikv::Status read_status, close_status;
  std::string read_value;
  std::thread reader([&] { read_status = db->Get({}, "old", &read_value); });
  CHECK(get_gate.WaitEntered());
  std::atomic<bool> close_done{false};
  std::thread closer([&] {
    close_status = db->Close();
    close_done = true;
  });
  CHECK(WaitUntil([&] { return impl->GetAdmissionClosedForTest(); }));
  CHECK(!close_done.load());
  flush_gate.Release();
  CHECK(!close_done.load());
  get_gate.Release();
  reader.join();
  closer.join();
  CHECK_OK(read_status);
  CHECK_EQ_QUIET(read_value, large_value);
  CHECK_OK(close_status);
  CHECK_EQ(impl->ActiveGetsForTest(), 0u);
  delete db;

  minikv::Options options;
  options.create_if_missing = false;
  options.sync = false;
  CHECK_OK(minikv::DB::Open(options, "testdata/get_close_flush", &db));
  CHECK_OK(db->Get({}, "old", &value));
  CHECK_EQ_QUIET(value, large_value);
  CHECK_OK(db->Close());
  delete db;
}

void TestFlushCloseOnly() {
  minikv::test::LogStep("Close waits for a lock-free Flush without a reader");
  minikv::DB* db = OpenDb("get_close_flush_only");
  if (!db) return;
  auto* impl = static_cast<minikv::DBImpl*>(db);
  Gate flush_gate;
  impl->SetBackgroundHookForTest([&](const char* point) {
    if (std::strcmp(point, "flush_scan_unlocked") == 0) flush_gate.Hold();
  });
  CHECK_OK(db->Put({}, "old", std::string(9000, 'z')));
  CHECK_OK(db->Put({}, "new", "value"));
  CHECK(flush_gate.WaitEntered());
  std::atomic<bool> close_done{false};
  minikv::Status close_status;
  std::thread closer([&] {
    close_status = db->Close();
    close_done = true;
  });
  CHECK(WaitUntil([&] { return impl->GetAdmissionClosedForTest(); }));
  CHECK(!close_done.load());
  flush_gate.Release();
  closer.join();
  CHECK_OK(close_status);
  CHECK_EQ(impl->ActiveGetsForTest(), 0u);
  delete db;
}

}  // namespace

int main() {
  minikv::test::LogSection("TEST SUITE: Get/Close lifecycle");
  std::filesystem::create_directories("testdata");
  TestRegisteredGetAndClose();
  TestAdmissionRace();
  TestFlushGetClose();
  TestFlushCloseOnly();
  return minikv::test::Report("test_get_close_lifecycle");
}
