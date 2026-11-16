#include <sys/wait.h>
#include <unistd.h>

#include <filesystem>
#include <string>

#include "engine/db_impl.h"
#include "engine/filename.h"
#include "engine/version_edit.h"
#include "minikv/db.h"
#include "tests/testharness.h"

namespace fs = std::filesystem;
namespace {

minikv::Options Options() {
  minikv::Options o;
  o.sync = true;
  o.write_buffer_size = 8 * 1024;
  o.disable_auto_compaction = true;
  return o;
}

void Run(const std::string& name, const std::string& hook, bool pause_flush) {
  const std::string dir = "testdata/wal_rotation_" + name;
  fs::remove_all(dir);
  fs::create_directories(dir);
  int progress[2];
  CHECK_EQ(::pipe(progress), 0);
  std::cout.flush();
  const pid_t child = ::fork();
  CHECK(child >= 0);
  if (child == 0) {
    ::close(progress[0]);
    minikv::DB* db = nullptr;
    if (!minikv::DB::Open(Options(), dir, &db).ok()) {
      ::_exit(20);
    }
    auto* impl = static_cast<minikv::DBImpl*>(db);
    if (pause_flush) {
      impl->SetBackgroundPausedForTest(true);
    }
    if (!hook.empty()) {
      impl->SetBackgroundHookForTest([hook](const char* reached) {
        if (hook == reached) {
          ::_exit(91);
        }
      });
    }
    minikv::WriteOptions w;
    w.sync = true;
    for (int i = 0; i < 200; ++i) {
      if (!db->Put(w, "key-" + std::to_string(i), std::string(256, 'v')).ok()) {
        ::_exit(21);
      }
      const int completed = i + 1;
      if (::write(progress[1], &completed, sizeof(completed)) !=
          sizeof(completed)) {
        ::_exit(22);
      }
      if (pause_flush) {
        minikv::VersionEdit current;
        bool found = false;
        if (!minikv::LoadManifest(minikv::Env::Default(), dir, &current, &found)
                 .ok()) {
          ::_exit(24);
        }
        if (found && current.prev_log_number != 0) {
          ::_exit(92);
        }
      }
    }
    ::_exit(23);
  }
  ::close(progress[1]);
  int completed = 0;
  int last_completed = 0;
  while (::read(progress[0], &completed, sizeof(completed)) ==
         sizeof(completed)) {
    last_completed = completed;
  }
  ::close(progress[0]);
  int status = 0;
  CHECK_EQ(::waitpid(child, &status, 0), child);
  CHECK(WIFEXITED(status));
  CHECK_EQ(WEXITSTATUS(status), pause_flush ? 92 : 91);
  CHECK(last_completed > 0);

  minikv::VersionEdit manifest;
  bool found = false;
  CHECK_OK(
      minikv::LoadManifest(minikv::Env::Default(), dir, &manifest, &found));
  CHECK(found);
  minikv::test::Log(
      "  " + name + ": writes=" + std::to_string(last_completed) +
      " current_wal=" + std::to_string(manifest.log_number) +
      " previous_wal=" + std::to_string(manifest.prev_log_number) +
      " sst_count=" + std::to_string(manifest.sst_numbers.size()));
  CHECK(manifest.log_number > 1);
  CHECK(fs::exists(minikv::LogFileName(dir, manifest.log_number)));
  if (hook == "flush_manifest_installed") {
    CHECK_EQ(manifest.prev_log_number, uint64_t(0));
    CHECK(!manifest.sst_numbers.empty());
    // 钩子在删除过时 WAL 前触发。
    CHECK(fs::exists(minikv::LogFileName(dir, 1)));
  } else {
    CHECK(manifest.prev_log_number != 0);
    CHECK(fs::exists(minikv::LogFileName(dir, manifest.prev_log_number)));
    if (hook == "flush_sst_synced") {
      CHECK(manifest.sst_numbers.empty());
    }
  }

  minikv::DB* db = nullptr;
  const auto opened = minikv::DB::Open(Options(), dir, &db);
  minikv::test::Log("  recovered Open: " + opened.ToString());
  CHECK_OK(opened);
  if (!opened.ok()) {
    return;
  }
  for (int i = 0; i < last_completed; ++i) {
    std::string value;
    CHECK_OK_QUIET(db->Get({}, "key-" + std::to_string(i), &value));
    CHECK_EQ_QUIET(value, std::string(256, 'v'));
  }
  CHECK_OK(db->Close());
  delete db;
}

}  // 命名空间

int main() {
  minikv::test::LogSection("WAL rotation and Flush installation boundaries");
  fs::create_directories("testdata");
  minikv::test::LogStep("crash after rotation with flush paused");
  Run("rotation_paused", "", true);
  minikv::test::LogStep("crash after SST sync, before MANIFEST install");
  Run("sst_synced", "flush_sst_synced", false);
  minikv::test::LogStep(
      "crash after MANIFEST install, before obsolete WAL deletion");
  Run("manifest_installed", "flush_manifest_installed", false);
  return minikv::test::Report("test_wal_rotation_boundaries");
}
