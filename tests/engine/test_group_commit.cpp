#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "engine/db_impl.h"
#include "engine/wal.h"
#include "minikv/db.h"
#include "tests/testharness.h"

namespace fs = std::filesystem;
namespace {

std::atomic<int> wal_syncs{0};
std::atomic<int> wal_writes{0};
std::atomic<int> fail_write_call{0};
std::atomic<bool> fail_next_sync{false};
std::mutex sync_mutex;
std::condition_variable sync_cv;
bool block_sync = false;
bool sync_entered = false;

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

minikv::Options GroupOptions(int writers) {
  minikv::Options o;
  o.sync = true;
  o.write_buffer_size = 1024 * 1024;
  o.disable_auto_compaction = true;
  o.enable_group_commit = true;
  o.group_commit_max_writers = writers;
  o.group_commit_max_bytes = 64 * 1024;
  o.group_commit_wait_us = 500000;
  return o;
}

bool WaitUntil(const std::function<bool()>& condition) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!condition()) {
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

std::vector<minikv::Status> ConcurrentPuts(minikv::DB* db,
                                           const std::vector<bool>& sync,
                                           const std::string& prefix) {
  std::atomic<int> ready{0};
  std::atomic<bool> go{false};
  std::vector<minikv::Status> results(sync.size());
  std::vector<std::thread> threads;
  for (size_t i = 0; i < sync.size(); ++i) {
    threads.emplace_back([&, i] {
      ++ready;
      while (!go.load()) {
        std::this_thread::yield();
      }
      minikv::WriteOptions w;
      w.sync = sync[i];
      results[i] = db->Put(w, prefix + std::to_string(i), "value");
    });
  }
  CHECK(
      WaitUntil([&] { return ready.load() == static_cast<int>(sync.size()); }));
  go = true;
  for (auto& t : threads) {
    t.join();
  }
  return results;
}

void CheckKeys(minikv::DB* db, const std::string& prefix, size_t count) {
  for (size_t i = 0; i < count; ++i) {
    std::string value;
    CHECK_OK_QUIET(db->Get({}, prefix + std::to_string(i), &value));
    CHECK_EQ_QUIET(value, std::string("value"));
  }
}

int CountWalRecords(const std::string& path) {
  std::unique_ptr<minikv::SequentialFile> file;
  CHECK_OK(minikv::Env::Default()->NewSequentialFile(path, &file));
  minikv::WalReader reader(std::move(file));
  int count = 0;
  minikv::Slice record;
  std::string scratch;
  minikv::Status status;
  while (reader.ReadRecord(&record, &scratch, &status)) {
    ++count;
  }
  CHECK_OK(status);
  return count;
}

void TestSyncGroup(const std::string& name, const std::vector<bool>& sync,
                   int expected_syncs) {
  const std::string dir = "testdata/group_commit_" + name;
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(
      minikv::DB::Open(GroupOptions(static_cast<int>(sync.size())), dir, &db));
  wal_syncs = 0;
  const auto results = ConcurrentPuts(db, sync, "key-");
  for (const auto& result : results) {
    CHECK_OK_QUIET(result);
  }
  minikv::test::Log("  " + name +
                    " WAL fsync count=" + std::to_string(wal_syncs.load()));
  CHECK_EQ(wal_syncs.load(), expected_syncs);
  CheckKeys(db, "key-", sync.size());
  CHECK_OK(db->Close());
  delete db;
  CHECK_EQ(CountWalRecords(dir + "/000001.log"), static_cast<int>(sync.size()));
  CHECK_OK(
      minikv::DB::Open(GroupOptions(static_cast<int>(sync.size())), dir, &db));
  CheckKeys(db, "key-", sync.size());
  CHECK_OK(db->Close());
  delete db;
}

void TestSyncFailure() {
  const std::string dir = "testdata/group_commit_sync_fail";
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(GroupOptions(4), dir, &db));
  wal_syncs = 0;
  fail_next_sync = true;
  const auto results = ConcurrentPuts(db, {true, true, true, true}, "failed-");
  for (const auto& result : results) {
    minikv::test::Log("  grouped failure: " + result.ToString());
    CHECK(result.IsIOError());
    CHECK(result.message().find("outcome unknown") != std::string::npos);
  }
  CHECK_EQ(wal_syncs.load(), 1);
  CHECK(db->Put({}, "later", "value").IsIOError());
  std::string value;
  CHECK(db->Get({}, "failed-0", &value).IsIOError());
  CHECK(db->Close().IsIOError());
  CHECK(db->Close().IsIOError());
  delete db;
  CHECK_OK(minikv::DB::Open(GroupOptions(4), dir, &db));
  CheckKeys(db, "failed-", 4);
  CHECK_OK(db->Close());
  delete db;
}

void TestApplyFailure() {
  const std::string dir = "testdata/group_commit_apply_fail";
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(GroupOptions(4), dir, &db));
  static_cast<minikv::DBImpl*>(db)->SetApplyFailureForTest(2);
  const auto results = ConcurrentPuts(db, {true, true, true, true}, "apply-");
  for (const auto& result : results) {
    CHECK(result.IsIOError());
    CHECK(result.message().find("outcome unknown") != std::string::npos);
  }
  std::string value;
  CHECK(db->Get({}, "apply-0", &value).IsIOError());
  CHECK(db->Put({}, "later", "value").IsIOError());
  CHECK(db->Close().IsIOError());
  delete db;
  CHECK_OK(minikv::DB::Open(GroupOptions(4), dir, &db));
  CheckKeys(db, "apply-", 4);
  CHECK_OK(db->Close());
  delete db;
}

void TestAppendFailure() {
  const std::string dir = "testdata/group_commit_append_fail";
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(GroupOptions(4), dir, &db));
  wal_writes = 0;
  wal_syncs = 0;
  fail_write_call = 3;  // 第二条独立 WAL 记录的头部。
  const auto results = ConcurrentPuts(db, {true, true, true, true}, "append-");
  fail_write_call = 0;
  for (const auto& result : results) {
    CHECK(result.IsIOError());
    CHECK(result.message().find("outcome unknown") != std::string::npos);
  }
  CHECK_EQ(wal_writes.load(), 3);
  CHECK_EQ(wal_syncs.load(), 0);
  std::string value;
  CHECK(db->Get({}, "append-0", &value).IsIOError());
  CHECK(db->Close().IsIOError());
  delete db;
  CHECK_OK(minikv::DB::Open(GroupOptions(4), dir, &db));
  int recovered = 0;
  for (int i = 0; i < 4; ++i) {
    const auto s = db->Get({}, "append-" + std::to_string(i), &value);
    if (s.ok()) {
      ++recovered;
    } else {
      CHECK(s.IsNotFound());
    }
  }
  CHECK_EQ(recovered, 1);
  CHECK_OK(db->Close());
  delete db;
}

void TestRotation() {
  const std::string dir = "testdata/group_commit_rotation";
  fs::remove_all(dir);
  auto options = GroupOptions(4);
  options.write_buffer_size = 8 * 1024;
  options.group_commit_wait_us = 2000;
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  std::vector<std::thread> threads;
  std::atomic<int> failures{0};
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < 30; ++i) {
        const std::string key =
            "rotation-" + std::to_string(t) + "-" + std::to_string(i);
        if (!db->Put({}, key, std::string(256, 'v')).ok()) {
          ++failures;
        }
      }
    });
  }
  for (auto& t : threads) {
    t.join();
  }
  CHECK_EQ(failures.load(), 0);
  CHECK_OK(db->Close());
  delete db;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  for (int t = 0; t < 4; ++t) {
    for (int i = 0; i < 30; ++i) {
      const std::string key =
          "rotation-" + std::to_string(t) + "-" + std::to_string(i);
      std::string value;
      CHECK_OK_QUIET(db->Get({}, key, &value));
      CHECK_EQ_QUIET(value, std::string(256, 'v'));
    }
  }
  CHECK_OK(db->Close());
  delete db;
}

void TestOversizedSingleWriter() {
  const std::string dir = "testdata/group_commit_single_over_cap";
  fs::remove_all(dir);
  auto options = GroupOptions(4);
  options.group_commit_max_bytes = 1;
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  wal_syncs = 0;
  const auto results = ConcurrentPuts(db, {true, true, true, true}, "single-");
  for (const auto& result : results) {
    CHECK_OK_QUIET(result);
  }
  CHECK_EQ(wal_syncs.load(), 4);
  CheckKeys(db, "single-", 4);
  CHECK_OK(db->Close());
  delete db;
}

void TestCloseWithPausedFlush() {
  const std::string dir = "testdata/group_commit_close_flush";
  fs::remove_all(dir);
  auto options = GroupOptions(1);
  options.write_buffer_size = 8 * 1024;
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  static_cast<minikv::DBImpl*>(db)->SetBackgroundPausedForTest(true);
  std::atomic<int> acknowledged{0};
  std::thread writer([&] {
    for (int i = 0; i < 80; ++i) {
      if (!db->Put({}, "paused-" + std::to_string(i), std::string(256, 'v'))
               .ok()) {
        break;
      }
      ++acknowledged;
    }
  });
  CHECK(WaitUntil([&] { return acknowledged.load() >= 20; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  const auto closed = db->Close();
  CHECK_OK(closed);
  writer.join();
  const int completed = acknowledged.load();
  delete db;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  for (int i = 0; i < completed; ++i) {
    std::string value;
    CHECK_OK_QUIET(db->Get({}, "paused-" + std::to_string(i), &value));
    CHECK_EQ_QUIET(value, std::string(256, 'v'));
  }
  CHECK_OK(db->Close());
  delete db;
}

void TestCloseDrain() {
  const std::string dir = "testdata/group_commit_close";
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  auto options = GroupOptions(1);
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  {
    std::lock_guard<std::mutex> lock(sync_mutex);
    block_sync = true;
    sync_entered = false;
  }
  minikv::Status first;
  std::thread g1([&] { first = db->Put({}, "g1", "value"); });
  {
    std::unique_lock<std::mutex> lock(sync_mutex);
    CHECK(sync_cv.wait_for(lock, std::chrono::seconds(5),
                           [] { return sync_entered; }));
  }
  minikv::Status pending;
  std::atomic<bool> pending_done{false};
  std::thread g2([&] {
    pending = db->Put({}, "g2", "value");
    pending_done = true;
  });
  CHECK(WaitUntil([&] {
    return static_cast<minikv::DBImpl*>(db)->WaitingWritersForTest() == 1;
  }));
  minikv::Status close1, close2;
  std::thread closer1([&] { close1 = db->Close(); });
  std::thread closer2([&] { close2 = db->Close(); });
  CHECK(WaitUntil([&] { return pending_done.load(); }));
  CHECK(pending.IsIOError());
  CHECK(pending.message().find("not executed") != std::string::npos);
  {
    std::lock_guard<std::mutex> lock(sync_mutex);
    block_sync = false;
  }
  sync_cv.notify_all();
  g1.join();
  g2.join();
  closer1.join();
  closer2.join();
  CHECK_OK(first);
  CHECK_OK(close1);
  CHECK_OK(close2);
  delete db;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  std::string value;
  CHECK_OK(db->Get({}, "g1", &value));
  CHECK(db->Get({}, "g2", &value).IsNotFound());
  CHECK_OK(db->Close());
  delete db;
}

}  // 命名空间

extern "C" int __real_fsync(int fd);
extern "C" ssize_t __real_write(int fd, const void* buf, size_t count);
extern "C" ssize_t __wrap_write(int fd, const void* buf, size_t count) {
  if (IsWalFd(fd)) {
    const int call = ++wal_writes;
    if (call == fail_write_call.load()) {
      errno = EIO;
      return -1;
    }
  }
  return __real_write(fd, buf, count);
}
extern "C" int __wrap_fsync(int fd) {
  if (IsWalFd(fd)) {
    ++wal_syncs;
    {
      std::unique_lock<std::mutex> lock(sync_mutex);
      if (block_sync) {
        sync_entered = true;
        sync_cv.notify_all();
        sync_cv.wait(lock, [] { return !block_sync; });
      }
    }
    if (fail_next_sync.exchange(false)) {
      errno = EIO;
      return -1;
    }
  }
  return __real_fsync(fd);
}

int main() {
  minikv::test::LogSection("Group Commit V1 sync, recovery and Close");
  fs::create_directories("testdata");
  minikv::test::LogStep("eight sync writers share one WAL fsync");
  TestSyncGroup("all_true", std::vector<bool>(8, true), 1);
  minikv::test::LogStep("mixed sync writers share one WAL fsync");
  TestSyncGroup("mixed", {true, false, true, false}, 1);
  minikv::test::LogStep("all false group skips WAL fsync before Close");
  TestSyncGroup("all_false", std::vector<bool>(4, false), 0);
  minikv::test::LogStep("group fsync EIO becomes sticky unknown outcome");
  TestSyncFailure();
  minikv::test::LogStep(
      "middle Writer WAL append failure retains valid prefix");
  TestAppendFailure();
  minikv::test::LogStep("partial group Apply is hidden until recovery");
  TestApplyFailure();
  minikv::test::LogStep("concurrent groups cross WAL/MemTable generations");
  TestRotation();
  minikv::test::LogStep("one Writer larger than group byte cap stays intact");
  TestOversizedSingleWriter();
  minikv::test::LogStep("Close releases a Writer blocked behind paused Flush");
  TestCloseWithPausedFlush();
  minikv::test::LogStep("Close cancels pending G2 and drains G1");
  TestCloseDrain();
  return minikv::test::Report("test_group_commit");
}
