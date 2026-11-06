#include "engine/db_impl.h"
#include "engine/filename.h"
#include "engine/version_edit.h"
#include "minikv/db.h"
#include "tests/testharness.h"

#include <sys/wait.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <string>

namespace fs = std::filesystem;
namespace {

minikv::Options Options(size_t buffer_size = 1024 * 1024) {
  minikv::Options o;
  o.sync = true;
  o.write_buffer_size = buffer_size;
  o.disable_auto_compaction = true;
  return o;
}

void CopyDb(const std::string& source, const std::string& target) {
  fs::remove_all(target);
  fs::copy(source, target, fs::copy_options::recursive);
}

minikv::VersionEdit Manifest(const std::string& dir) {
  minikv::VersionEdit edit;
  bool found = false;
  CHECK_OK(minikv::LoadManifest(minikv::Env::Default(), dir, &edit, &found));
  CHECK(found);
  return edit;
}

void ExpectMissingWalCorruption(const std::string& dir,
                                const std::string& expected_message) {
  minikv::DB* db = nullptr;
  const auto status = minikv::DB::Open(Options(8 * 1024), dir, &db);
  minikv::test::Log("  Open: " + status.ToString());
  CHECK(status.IsCorruption());
  CHECK_EQ(status.message(), expected_message);
  CHECK(db == nullptr);
  if (db) { db->Close().ok(); delete db; }
}

void TestFreshDb(const std::string& root) {
  const std::string dir = root + "/fresh";
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(), dir, &db));
  const auto edit = Manifest(dir);
  CHECK_EQ(edit.log_number, uint64_t(1));
  CHECK(fs::exists(minikv::LogFileName(dir, edit.log_number)));
  CHECK_OK(db->Put({}, "fresh", "value"));
  CHECK_OK(db->Close());
  delete db;
  CHECK_OK(minikv::DB::Open(Options(), dir, &db));
  std::string value;
  CHECK_OK(db->Get({}, "fresh", &value));
  CHECK_EQ(value, std::string("value"));
  CHECK_OK(db->Close());
  delete db;

  const std::string missing = root + "/missing_initial_current";
  CopyDb(dir, missing);
  const auto missing_edit = Manifest(missing);
  CHECK(fs::remove(minikv::LogFileName(missing, missing_edit.log_number)));
  ExpectMissingWalCorruption(missing, "referenced current WAL is missing");
}

void TestManifestlessBootstrap(const std::string& root) {
  // A file left before the first MANIFEST was ever installed is not a
  // committed database; no prior Open could have returned success.
  const std::string dir = root + "/orphan_before_manifest";
  fs::remove_all(dir);
  fs::create_directories(dir);
  std::ofstream orphan(dir + "/000001.log", std::ios::binary);
  orphan << "uncommitted bootstrap";
  orphan.close();
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(), dir, &db));
  CHECK_EQ(fs::file_size(dir + "/000001.log"), uintmax_t(0));
  CHECK_OK(db->Put({}, "fresh", "value"));
  CHECK_OK(db->Close());
  delete db;
  CHECK_OK(minikv::DB::Open(Options(), dir, &db));
  std::string value;
  CHECK_OK(db->Get({}, "fresh", &value));
  CHECK_EQ(value, std::string("value"));
  CHECK_OK(db->Close());
  delete db;
}

void MakePrevFixture(const std::string& dir) {
  fs::remove_all(dir);
  fs::create_directories(dir);
  std::cout.flush();
  const pid_t child = ::fork();
  CHECK(child >= 0);
  if (child == 0) {
    minikv::DB* db = nullptr;
    if (!minikv::DB::Open(Options(8 * 1024), dir, &db).ok()) ::_exit(20);
    static_cast<minikv::DBImpl*>(db)->SetBackgroundPausedForTest(true);
    for (int i = 0; i < 100; ++i) {
      if (!db->Put({}, "k" + std::to_string(i),
                   std::string(256, 'v')).ok()) ::_exit(21);
      minikv::VersionEdit edit;
      bool found = false;
      if (!minikv::LoadManifest(minikv::Env::Default(), dir, &edit, &found).ok())
        ::_exit(22);
      if (found && edit.prev_log_number != 0) ::_exit(0);
    }
    ::_exit(23);
  }
  int status = 0;
  CHECK_EQ(::waitpid(child, &status, 0), child);
  CHECK(WIFEXITED(status));
  CHECK_EQ(WEXITSTATUS(status), 0);
}

void TestPrevAndCurrent(const std::string& root) {
  const std::string original = root + "/two_wals";
  MakePrevFixture(original);
  const auto edit = Manifest(original);
  CHECK(edit.prev_log_number != 0);
  CHECK(edit.log_number != edit.prev_log_number);
  CHECK(fs::exists(minikv::LogFileName(original, edit.log_number)));
  CHECK(fs::exists(minikv::LogFileName(original, edit.prev_log_number)));
  minikv::test::Log("  current=" + std::to_string(edit.log_number) +
                    " prev=" + std::to_string(edit.prev_log_number));

  const std::string missing_current = root + "/missing_current_with_prev";
  CopyDb(original, missing_current);
  CHECK(fs::remove(minikv::LogFileName(missing_current, edit.log_number)));
  ExpectMissingWalCorruption(missing_current,
                             "referenced current WAL is missing");

  const std::string missing_prev = root + "/missing_prev_with_current";
  CopyDb(original, missing_prev);
  CHECK(fs::remove(minikv::LogFileName(missing_prev, edit.prev_log_number)));
  ExpectMissingWalCorruption(missing_prev,
                             "referenced previous WAL is missing");

  const std::string intact = root + "/two_wals_intact";
  CopyDb(original, intact);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(8 * 1024), intact, &db));
  std::string value;
  CHECK_OK(db->Get({}, "k0", &value));
  CHECK_EQ(value, std::string(256, 'v'));
  CHECK_OK(db->Close());
  delete db;
}

}  // namespace

int main() {
  minikv::test::LogSection("MANIFEST references to current and previous WAL");
  const std::string root = "testdata/wal_missing_current";
  fs::create_directories("testdata");
  fs::remove_all(root);
  fs::create_directories(root);
  minikv::test::LogStep("new DB has WAL before manifest-backed success");
  TestFreshDb(root);
  minikv::test::LogStep("manifestless bootstrap artifact may be replaced");
  TestManifestlessBootstrap(root);
  minikv::test::LogStep("missing current or previous WAL fails closed");
  TestPrevAndCurrent(root);
  return minikv::test::Report("test_wal_missing_current");
}
