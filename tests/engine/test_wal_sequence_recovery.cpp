#include <filesystem>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "engine/db_impl.h"
#include "engine/dbformat.h"
#include "engine/filename.h"
#include "engine/version_edit.h"
#include "engine/wal.h"
#include "engine/write_batch.h"
#include "minikv/db.h"
#include "tests/testharness.h"

namespace fs = std::filesystem;
namespace {

using Record = std::pair<minikv::SequenceNumber, std::string>;

minikv::Options Options(size_t buffer_size = 1024 * 1024) {
  minikv::Options o;
  o.sync = true;
  o.write_buffer_size = buffer_size;
  o.disable_auto_compaction = true;
  return o;
}

void MakeEmptyDb(const std::string& dir) {
  fs::remove_all(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(), dir, &db));
  CHECK_OK(db->Close());
  delete db;
}

void ReplaceCurrentWal(const std::string& dir,
                       const std::vector<Record>& records) {
  minikv::VersionEdit manifest;
  bool found = false;
  CHECK_OK(
      minikv::LoadManifest(minikv::Env::Default(), dir, &manifest, &found));
  CHECK(found);
  const std::string path = minikv::LogFileName(dir, manifest.log_number);
  std::unique_ptr<minikv::WritableFile> file;
  CHECK_OK(minikv::Env::Default()->NewWritableFile(path, &file));
  minikv::WalWriter writer(std::move(file));
  for (const auto& record : records) {
    minikv::WriteBatch batch;
    batch.SetSequence(record.first);
    batch.Put(record.second, "value");
    CHECK_OK(writer.AddRecord(batch.Contents()));
  }
  CHECK_OK(writer.Sync());
  CHECK_OK(writer.Close());
}

void CheckCorruption(const std::string& dir, const std::string& name) {
  minikv::DB* db = nullptr;
  const auto status = minikv::DB::Open(Options(), dir, &db);
  minikv::test::Log("  " + name + " Open=" + status.ToString());
  CHECK(status.IsCorruption());
  CHECK(db == nullptr);
  if (db) {
    db->Close().ok();
    delete db;
  }
}

void TestWalSequenceCases() {
  const std::string root = "testdata/wal_sequence";
  fs::remove_all(root);
  fs::create_directories(root);

  const std::string gap = root + "/valid_gap";
  MakeEmptyDb(gap);
  ReplaceCurrentWal(gap, {{1, "first"}, {3, "third"}});
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(), gap, &db));
  std::string value;
  CHECK_OK(db->Get({}, "first", &value));
  CHECK_OK(db->Get({}, "third", &value));
  CHECK_OK(db->Put({}, "fourth", "value"));
  CHECK_OK(db->Close());
  delete db;
  std::unique_ptr<minikv::SequentialFile> file;
  CHECK_OK(
      minikv::Env::Default()->NewSequentialFile(gap + "/000001.log", &file));
  minikv::WalReader reader(std::move(file));
  minikv::Slice payload;
  std::string scratch;
  minikv::SequenceNumber last_start = 0;
  while (true) {
    minikv::Status status;
    if (!reader.ReadRecord(&payload, &scratch, &status)) {
      CHECK_OK(status);
      break;
    }
    minikv::WriteBatch batch;
    batch.SetContents(payload);
    CHECK_OK(batch.Validate());
    last_start = batch.Sequence();
  }
  CHECK_EQ(last_start, minikv::SequenceNumber(4));

  const std::string overlap = root + "/overlap";
  MakeEmptyDb(overlap);
  ReplaceCurrentWal(overlap, {{1, "first"}, {1, "duplicate"}});
  CheckCorruption(overlap, "overlap");

  const std::string reverse = root + "/reverse";
  MakeEmptyDb(reverse);
  ReplaceCurrentWal(reverse, {{2, "second"}, {1, "first"}});
  CheckCorruption(reverse, "reverse");

  const std::string zero = root + "/zero";
  MakeEmptyDb(zero);
  ReplaceCurrentWal(zero, {{0, "zero"}});
  CheckCorruption(zero, "zero");

  const std::string overflow = root + "/overflow";
  MakeEmptyDb(overflow);
  ReplaceCurrentWal(overflow, {{minikv::kMaxSequenceNumber + 1, "overflow"}});
  CheckCorruption(overflow, "overflow");

  const std::string maximum = root + "/maximum";
  MakeEmptyDb(maximum);
  ReplaceCurrentWal(maximum, {{minikv::kMaxSequenceNumber, "maximum"}});
  CHECK_OK(minikv::DB::Open(Options(), maximum, &db));
  CHECK_OK(db->Get({}, "maximum", &value));
  CHECK_EQ(value, std::string("value"));
  const auto exhausted = db->Put({}, "next", "value");
  minikv::test::Log("  max+1 Put=" + exhausted.ToString());
  CHECK(exhausted.IsInvalidArgument());
  CHECK_OK(db->Close());
  delete db;
}

void TestSstOverlap() {
  const std::string dir = "testdata/wal_sequence_sst_overlap";
  fs::remove_all(dir);
  auto options = Options(512);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(options, dir, &db));
  CHECK_OK(db->Put({}, "sst_key", std::string(1024, 'v')));
  CHECK_OK(db->Put({}, "current_key", "value"));
  auto* impl = static_cast<minikv::DBImpl*>(db);
  impl->WaitForBackgroundForTest();
  CHECK(impl->SstCountForTest() > 0);
  CHECK_OK(db->Close());
  delete db;

  ReplaceCurrentWal(dir, {{1, "duplicate_sst_sequence"}});
  db = nullptr;
  const auto status = minikv::DB::Open(options, dir, &db);
  minikv::test::Log("  SST/WAL overlap Open=" + status.ToString());
  CHECK(status.IsCorruption());
  CHECK(db == nullptr);
  if (db) {
    db->Close().ok();
    delete db;
  }
}

}  // 命名空间

int main() {
  minikv::test::LogSection("WAL sequence order, range, and SST overlap");
  fs::create_directories("testdata");
  TestWalSequenceCases();
  TestSstOverlap();
  return minikv::test::Report("test_wal_sequence_recovery");
}
