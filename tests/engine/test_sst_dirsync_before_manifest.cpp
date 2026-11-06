#include "engine/db_impl.h"
#include "engine/filename.h"
#include "engine/version_edit.h"
#include "minikv/db.h"
#include "tests/testharness.h"

#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <filesystem>
#include <string>

namespace fs = std::filesystem;
namespace {

std::atomic<bool> fail_next_dir_sync{false};
std::atomic<bool> dir_sync_failed{false};

minikv::Options Options(bool compaction) {
  minikv::Options options;
  options.sync = true;
  options.write_buffer_size = 8 * 1024;
  options.disable_auto_compaction = !compaction;
  options.compaction_trigger = 2;
  return options;
}

bool IsTestDirectory(int fd) {
  struct stat st {};
  if (::fstat(fd, &st) != 0 || !S_ISDIR(st.st_mode)) return false;
  char link_name[64];
  std::snprintf(link_name, sizeof(link_name), "/proc/self/fd/%d", fd);
  char target[4096];
  const ssize_t n = ::readlink(link_name, target, sizeof(target) - 1);
  if (n < 0) return false;
  target[n] = '\0';
  return std::string(target).find("sst_dirsync_before_manifest_") !=
         std::string::npos;
}

size_t CountSstFiles(const std::string& dir) {
  size_t count = 0;
  for (const auto& entry : fs::directory_iterator(dir))
    if (entry.path().extension() == ".sst") ++count;
  return count;
}

void CheckAcknowledged(minikv::DB* db, int count) {
  for (int i = 0; i < count; ++i) {
    std::string value;
    CHECK_OK_QUIET(db->Get({}, "key-" + std::to_string(i), &value));
    CHECK_EQ_QUIET(value, std::string(256, 'v'));
  }
}

void Run(bool compaction) {
  fail_next_dir_sync = false;
  dir_sync_failed = false;
  const std::string name = compaction ? "compaction" : "flush";
  const std::string dir = "testdata/sst_dirsync_before_manifest_" + name +
                          "_" + std::to_string(::getpid());
  fs::remove_all(dir);
  fs::create_directories(dir);
  const auto options = Options(compaction);

  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  if (!db) return;
  static_cast<minikv::DBImpl*>(db)->SetBackgroundHookForTest(
      [compaction](const char* reached) {
        if (std::string(reached) ==
            (compaction ? "compaction_sst_synced" : "flush_sst_synced"))
          fail_next_dir_sync = true;
      });

  int acknowledged = 0;
  for (int i = 0; i < 600 && !dir_sync_failed.load(); ++i) {
    const auto status = db->Put({}, "key-" + std::to_string(i),
                                std::string(256, 'v'));
    if (!status.ok()) {
      minikv::test::Log("  " + name + " Put stopped: " + status.ToString());
      break;
    }
    ++acknowledged;
  }
  CHECK(dir_sync_failed.load());
  CHECK(acknowledged > 0);
  const auto close = db->Close();
  minikv::test::Log("  " + name + " Close: " + close.ToString());
  CHECK(close.IsIOError());
  delete db;

  minikv::VersionEdit manifest;
  bool found = false;
  CHECK_OK(minikv::LoadManifest(minikv::Env::Default(), dir, &manifest, &found));
  CHECK(found);
  minikv::test::Log("  " + name + " current WAL=" +
                    std::to_string(manifest.log_number) +
                    " prev WAL=" + std::to_string(manifest.prev_log_number) +
                    " MANIFEST SSTs=" + std::to_string(manifest.sst_numbers.size()) +
                    " physical SSTs=" + std::to_string(CountSstFiles(dir)) +
                    " acknowledged=" + std::to_string(acknowledged));
  if (compaction) {
    CHECK_EQ(manifest.sst_numbers.size(), size_t(2));
    CHECK_EQ(CountSstFiles(dir), manifest.sst_numbers.size());
    for (uint64_t number : manifest.sst_numbers)
      CHECK(fs::exists(minikv::TableFileName(dir, number)));
  } else {
    CHECK_EQ(manifest.sst_numbers.size(), size_t(0));
    CHECK_EQ(CountSstFiles(dir), size_t(0));
    CHECK(manifest.prev_log_number != 0);
    CHECK(fs::exists(minikv::LogFileName(dir, manifest.prev_log_number)));
  }

  CHECK_OK(minikv::DB::Open(options, dir, &db));
  if (db) {
    CheckAcknowledged(db, acknowledged);
    CHECK_OK(db->Close());
    delete db;
  }
}

}  // namespace

extern "C" int __real_fsync(int fd);

extern "C" int __wrap_fsync(int fd) {
  if (fail_next_dir_sync.load() && IsTestDirectory(fd)) {
    fail_next_dir_sync = false;
    dir_sync_failed = true;
    errno = EIO;
    return -1;
  }
  return __real_fsync(fd);
}

int main() {
  minikv::test::LogSection("SST name sync before MANIFEST installation");
  fs::create_directories("testdata");
  Run(false);
  Run(true);
  return minikv::test::Report("test_sst_dirsync_before_manifest");
}
