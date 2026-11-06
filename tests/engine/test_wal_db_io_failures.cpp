#include "minikv/db.h"
#include "tests/testharness.h"

#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <filesystem>
#include <string>

namespace fs = std::filesystem;

namespace {
std::atomic<int> wal_writes{0};
std::atomic<int> wal_syncs{0};
std::atomic<int> fail_write_call{0};
std::atomic<bool> fail_sync{false};

bool IsWalFd(int fd) {
  char link_name[64];
  std::snprintf(link_name, sizeof(link_name), "/proc/self/fd/%d", fd);
  char target[4096];
  const ssize_t n = ::readlink(link_name, target, sizeof(target) - 1);
  if (n < 0) return false;
  target[n] = '\0';
  const std::string path(target);
  return path.size() >= 4 && path.compare(path.size() - 4, 4, ".log") == 0;
}

void ResetCounters() {
  wal_writes = 0;
  wal_syncs = 0;
  fail_write_call = 0;
  fail_sync = false;
}

minikv::Options Options(bool sync) {
  minikv::Options o;
  o.sync = sync;
  o.write_buffer_size = 1024 * 1024;
  o.disable_auto_compaction = true;
  return o;
}

void CheckGet(minikv::DB* db, const std::string& key,
              bool found, const std::string& expected = "") {
  std::string value;
  const auto s = db->Get({}, key, &value);
  if (found) {
    CHECK_OK(s);
    if (s.ok()) CHECK_EQ(value, expected);
  } else {
    CHECK(s.IsNotFound());
  }
}

void CheckSyncSelection() {
  const std::string dir = "testdata/wal_db_sync_selection";
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(false), dir, &db));
  ResetCounters();
  minikv::WriteOptions inherited;
  CHECK_OK(db->Put(inherited, "a", "1"));
  CHECK_EQ(wal_syncs.load(), 0);
  minikv::WriteOptions force_true;
  force_true.sync = true;
  CHECK_OK(db->Put(force_true, "b", "2"));
  CHECK_EQ(wal_syncs.load(), 1);
  minikv::WriteOptions force_false;
  force_false.sync = false;
  CHECK_OK(db->Put(force_false, "c", "3"));
  CHECK_EQ(wal_syncs.load(), 1);
  CHECK_EQ(wal_writes.load(), 6);
  CHECK_OK(db->Close());
  CHECK_EQ(wal_syncs.load(), 2);
  delete db;

  const std::string true_dir = "testdata/wal_db_sync_true";
  fs::remove_all(true_dir);
  CHECK_OK(minikv::DB::Open(Options(true), true_dir, &db));
  ResetCounters();
  CHECK_OK(db->Put(inherited, "x", "1"));
  CHECK_EQ(wal_syncs.load(), 1);
  CHECK_OK(db->Put(force_false, "y", "2"));
  CHECK_EQ(wal_syncs.load(), 1);
  CHECK_OK(db->Close());
  CHECK_EQ(wal_syncs.load(), 2);
  delete db;
}

void CheckWriteFailure(int failing_call) {
  const std::string dir = "testdata/wal_db_write_fail_" +
                          std::to_string(failing_call);
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(true), dir, &db));
  ResetCounters();
  fail_write_call = failing_call;
  const auto failed = db->Put({}, "failed", "value");
  minikv::test::Log("  write call " + std::to_string(failing_call) +
                    ": Put=" + failed.ToString());
  CHECK(failed.IsIOError());
  CHECK_EQ(wal_writes.load(), failing_call);
  CHECK_EQ(wal_syncs.load(), 0);
  std::string value;
  CHECK(db->Get({}, "failed", &value).IsIOError());
  CHECK(db->Put({}, "later", "value").IsIOError());
  CHECK_EQ(wal_writes.load(), failing_call);
  fail_write_call = 0;
  CHECK(db->Close().IsIOError());
  delete db;
  CHECK_OK(minikv::DB::Open(Options(true), dir, &db));
  CheckGet(db, "failed", false);
  CHECK_OK(db->Close());
  delete db;
}

void CheckSyncFailure() {
  const std::string dir = "testdata/wal_db_sync_fail";
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(true), dir, &db));
  ResetCounters();
  fail_sync = true;
  const auto failed = db->Put({}, "ambiguous", "value");
  minikv::test::Log("  fsync: Put=" + failed.ToString());
  CHECK(failed.IsIOError());
  CHECK_EQ(wal_writes.load(), 2);
  CHECK_EQ(wal_syncs.load(), 1);
  std::string value;
  CHECK(db->Get({}, "ambiguous", &value).IsIOError());
  CHECK(db->Put({}, "later", "value").IsIOError());
  CHECK_EQ(wal_writes.load(), 2);
  fail_sync = false;
  CHECK(db->Close().IsIOError());
  delete db;
  CHECK_OK(minikv::DB::Open(Options(true), dir, &db));
  // A complete record can be replayed even when the original Put returned IOError.
  CheckGet(db, "ambiguous", true, "value");
  CHECK_OK(db->Close());
  delete db;
}

}  // namespace

extern "C" ssize_t __real_write(int fd, const void* buf, size_t count);
extern "C" int __real_fsync(int fd);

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
    if (fail_sync.load()) {
      errno = EIO;
      return -1;
    }
  }
  return __real_fsync(fd);
}

int main() {
  minikv::test::LogSection("DB WAL sync selection and injected syscall errors");
  fs::create_directories("testdata");
  minikv::test::LogStep("global and per-write sync selection");
  CheckSyncSelection();
  minikv::test::LogStep("header write failure");
  CheckWriteFailure(1);
  minikv::test::LogStep("payload write failure");
  CheckWriteFailure(2);
  minikv::test::LogStep("fsync failure and ambiguous recovery");
  CheckSyncFailure();
  return minikv::test::Report("test_wal_db_io_failures");
}
