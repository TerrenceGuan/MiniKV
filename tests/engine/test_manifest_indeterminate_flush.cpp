#include "engine/db_impl.h"
#include "engine/filename.h"
#include "engine/version_edit.h"
#include "minikv/db.h"
#include "tests/testharness.h"

#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <fstream>
#include <filesystem>
#include <string>
#include <vector>

namespace fs = std::filesystem;
namespace {

std::atomic<bool> arm_directory_sync_failure{false};
std::atomic<int> target_directory_syncs_to_skip{0};
std::atomic<bool> directory_sync_failed{false};
std::atomic<bool> compaction_manifest_detected{false};
std::atomic<int> mode{0};  // 1 = Flush hook, 2 = Compaction rename transition
std::vector<uint64_t> old_ssts_at_rename;
std::vector<uint64_t> new_ssts_at_rename;
std::vector<uint64_t> manifest_ssts_at_failed_sync;
std::vector<std::string> sst_files_at_failed_sync;

minikv::Options Options() {
  minikv::Options options;
  options.sync = true;
  options.write_buffer_size = 8 * 1024;
  options.disable_auto_compaction = true;
  return options;
}

std::vector<uint64_t> ReadSsts(const std::string& path) {
  std::ifstream in(path);
  std::vector<uint64_t> numbers;
  std::string line;
  while (std::getline(in, line))
    if (line.rfind("sst=", 0) == 0)
      numbers.push_back(std::stoull(line.substr(4)));
  return numbers;
}

bool IsTargetDirectory(int fd) {
  struct stat st {};
  if (::fstat(fd, &st) != 0 || !S_ISDIR(st.st_mode)) return false;
  char link_name[64];
  std::snprintf(link_name, sizeof(link_name), "/proc/self/fd/%d", fd);
  char target[4096];
  const ssize_t n = ::readlink(link_name, target, sizeof(target) - 1);
  if (n < 0) return false;
  target[n] = '\0';
  return std::string(target).find("manifest_indeterminate_") !=
         std::string::npos;
}

}  // namespace

extern "C" int __real_fsync(int fd);
extern "C" int __real_rename(const char* src, const char* dst);

extern "C" int __wrap_rename(const char* src, const char* dst) {
  if (mode.load() == 2) {
    const std::string source(src);
    const std::string target(dst);
    if (source.find("manifest_indeterminate_compaction") != std::string::npos &&
        source.find("MANIFEST.tmp") != std::string::npos &&
        target.find("MANIFEST") != std::string::npos &&
        ReadSsts(target).size() == 2 && ReadSsts(source).size() == 1) {
      old_ssts_at_rename = ReadSsts(target);
      new_ssts_at_rename = ReadSsts(source);
      compaction_manifest_detected = true;
      arm_directory_sync_failure = true;
    }
  }
  return __real_rename(src, dst);
}

extern "C" int __wrap_fsync(int fd) {
  if (arm_directory_sync_failure.load() && IsTargetDirectory(fd)) {
    if (target_directory_syncs_to_skip.load() > 0) {
      --target_directory_syncs_to_skip;
      return __real_fsync(fd);
    }
    char link_name[64];
    std::snprintf(link_name, sizeof(link_name), "/proc/self/fd/%d", fd);
    char target[4096];
    const ssize_t n = ::readlink(link_name, target, sizeof(target) - 1);
    if (n > 0) {
      target[n] = '\0';
      manifest_ssts_at_failed_sync =
          ReadSsts(std::string(target) + "/MANIFEST");
      for (const auto& entry : fs::directory_iterator(target)) {
        if (entry.path().extension() == ".sst")
          sst_files_at_failed_sync.push_back(
              entry.path().filename().string());
      }
    }
    arm_directory_sync_failure = false;
    directory_sync_failed = true;
    errno = EIO;
    return -1;
  }
  return __real_fsync(fd);
}

void TestFlush() {
  mode = 1;
  arm_directory_sync_failure = false;
  target_directory_syncs_to_skip = 0;
  directory_sync_failed = false;
  const std::string dir = "testdata/manifest_indeterminate_flush_" +
                          std::to_string(::getpid());
  fs::remove_all(dir);
  fs::create_directories(dir);

  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(), dir, &db));
  auto* impl = static_cast<minikv::DBImpl*>(db);
  impl->SetBackgroundHookForTest([](const char* reached) {
    if (mode.load() == 1 && std::string(reached) == "flush_sst_synced") {
      target_directory_syncs_to_skip = 1;
      arm_directory_sync_failure = true;
    }
  });

  int acknowledged = 0;
  for (int i = 0; i < 200 && !directory_sync_failed.load(); ++i) {
    const auto status = db->Put({}, "key-" + std::to_string(i),
                                std::string(256, 'v'));
    if (!status.ok()) {
      minikv::test::Log("  Put stopped: " + status.ToString());
      break;
    }
    ++acknowledged;
  }
  CHECK(directory_sync_failed.load());
  CHECK(acknowledged > 0);
  const auto close = db->Close();
  minikv::test::Log("  Close: " + close.ToString());
  CHECK(close.IsIOError());
  delete db;
  // The injected failure belongs to the first DB instance only. Recovery
  // below must not accidentally re-arm the rename hook on its new MANIFEST.
  mode = 0;
  arm_directory_sync_failure = false;

  minikv::VersionEdit manifest;
  bool found = false;
  CHECK_OK(minikv::LoadManifest(minikv::Env::Default(), dir, &manifest, &found));
  CHECK(found);
  minikv::test::Log("  current WAL=" + std::to_string(manifest.log_number) +
                    " prev WAL=" + std::to_string(manifest.prev_log_number) +
                    " SST count=" + std::to_string(manifest.sst_numbers.size()));
  CHECK(!manifest.sst_numbers.empty());
  CHECK_EQ(manifest.prev_log_number, uint64_t(0));
  for (uint64_t number : manifest.sst_numbers)
    CHECK(fs::exists(minikv::TableFileName(dir, number)));
  // Preserve the previous WAL because the failed directory sync leaves the
  // durable MANIFEST version unknown, even if the new name is visible now.
  CHECK(fs::exists(minikv::LogFileName(dir, 1)));

  CHECK_OK(minikv::DB::Open(Options(), dir, &db));
  if (db) {
    for (int i = 0; i < acknowledged; ++i) {
      std::string value;
      CHECK_OK_QUIET(db->Get({}, "key-" + std::to_string(i), &value));
      CHECK_EQ_QUIET(value, std::string(256, 'v'));
    }
    CHECK_OK(db->Close());
    delete db;
  }
}

void TestCompaction() {
  mode = 2;
  arm_directory_sync_failure = false;
  target_directory_syncs_to_skip = 0;
  directory_sync_failed = false;
  compaction_manifest_detected = false;
  old_ssts_at_rename.clear();
  new_ssts_at_rename.clear();
  manifest_ssts_at_failed_sync.clear();
  sst_files_at_failed_sync.clear();
  const std::string dir = "testdata/manifest_indeterminate_compaction_" +
                          std::to_string(::getpid());
  fs::remove_all(dir);
  fs::create_directories(dir);
  minikv::Options options = Options();
  options.disable_auto_compaction = false;
  options.compaction_trigger = 2;

  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  int acknowledged = 0;
  for (int i = 0; i < 600 && !directory_sync_failed.load(); ++i) {
    const auto status = db->Put({}, "key-" + std::to_string(i),
                                std::string(256, 'v'));
    if (!status.ok()) {
      minikv::test::Log("  Compaction Put stopped: " + status.ToString());
      break;
    }
    ++acknowledged;
  }
  CHECK(compaction_manifest_detected.load());
  CHECK(directory_sync_failed.load());
  CHECK(acknowledged > 0);
  const auto close = db->Close();
  minikv::test::Log("  Compaction Close: " + close.ToString());
  CHECK(close.IsIOError());
  delete db;
  // Keep the recovery DB outside the one-shot failure injection window.
  mode = 0;
  arm_directory_sync_failure = false;

  minikv::VersionEdit manifest;
  bool found = false;
  CHECK_OK(minikv::LoadManifest(minikv::Env::Default(), dir, &manifest, &found));
  CHECK(found);
  CHECK_EQ(manifest.sst_numbers.size(), size_t(1));
  for (uint64_t number : manifest_ssts_at_failed_sync)
    minikv::test::Log("  MANIFEST SST at failed fsync: " +
                      std::to_string(number));
  for (const auto& name : sst_files_at_failed_sync)
    minikv::test::Log("  SST at failed fsync: " + name);
  size_t files = 0;
  for (const auto& entry : fs::directory_iterator(dir)) {
    if (entry.path().extension() == ".sst") {
      ++files;
      minikv::test::Log("  SST file: " + entry.path().filename().string());
    }
  }
  for (uint64_t number : old_ssts_at_rename) {
    minikv::test::Log("  prior MANIFEST SST: " + std::to_string(number));
    CHECK(fs::exists(minikv::TableFileName(dir, number)));
  }
  for (uint64_t number : new_ssts_at_rename)
    minikv::test::Log("  new MANIFEST SST: " + std::to_string(number));
  minikv::test::Log("  Compaction SST files=" + std::to_string(files) +
                    " MANIFEST refs=" + std::to_string(manifest.sst_numbers.size()) +
                    " acknowledged=" + std::to_string(acknowledged));
  CHECK(files >= 3);
  CHECK(fs::exists(minikv::TableFileName(dir, manifest.sst_numbers.front())));

  CHECK_OK(minikv::DB::Open(options, dir, &db));
  if (db) {
    for (int i = 0; i < acknowledged; ++i) {
      std::string value;
      CHECK_OK_QUIET(db->Get({}, "key-" + std::to_string(i), &value));
      CHECK_EQ_QUIET(value, std::string(256, 'v'));
    }
    CHECK_OK(db->Close());
    delete db;
  }
}

int main() {
  minikv::test::LogSection("Flush/Compaction MANIFEST directory sync failure");
  fs::create_directories("testdata");
  TestFlush();
  TestCompaction();
  return minikv::test::Report("test_manifest_indeterminate_flush");
}
