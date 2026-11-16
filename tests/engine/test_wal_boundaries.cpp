#include <sys/wait.h>
#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "engine/coding.h"
#include "engine/crc32c.h"
#include "engine/db_impl.h"
#include "engine/wal.h"
#include "engine/write_batch.h"
#include "minikv/db.h"
#include "tests/testharness.h"

namespace fs = std::filesystem;
namespace {

std::string ReadBytes(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(in), {});
}

void WriteBytes(const std::string& path, const std::string& bytes) {
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  CHECK(out.good());
}

std::vector<size_t> RecordOffsets(const std::string& bytes) {
  std::vector<size_t> offsets;
  size_t pos = 0;
  while (pos + 8 <= bytes.size()) {
    offsets.push_back(pos);
    const uint32_t length = minikv::DecodeFixed32(bytes.data() + pos + 4);
    if (length > bytes.size() - pos - 8) {
      break;
    }
    pos += 8 + length;
  }
  return offsets;
}

minikv::Options TestOptions() {
  minikv::Options o;
  o.sync = true;
  o.write_buffer_size = 1024 * 1024;
  o.disable_auto_compaction = true;
  return o;
}

void ResetDir(const std::string& path) {
  fs::remove_all(path);
  fs::create_directories(path);
}

void CopyDb(const std::string& source, const std::string& target) {
  fs::remove_all(target);
  fs::copy(source, target, fs::copy_options::recursive);
}

void MakeSixWriteFixture(const std::string& dir) {
  ResetDir(dir);
  const pid_t child = ::fork();
  CHECK(child >= 0);
  if (child == 0) {
    minikv::DB* db = nullptr;
    if (!minikv::DB::Open(TestOptions(), dir, &db).ok()) {
      ::_exit(20);
    }
    minikv::WriteOptions w;
    w.sync = true;
    for (int i = 1; i <= 6; ++i) {
      const std::string key = "k" + std::to_string(i);
      if (!db->Put(w, key, "v" + std::to_string(i)).ok()) {
        ::_exit(21);
      }
    }
    // 绕过 DB::Close；退出前六次 fsync 均已完成。
    ::_exit(0);
  }
  int status = 0;
  CHECK_EQ(::waitpid(child, &status, 0), child);
  CHECK(WIFEXITED(status));
  CHECK_EQ(WEXITSTATUS(status), 0);
}

void CheckSixKeys(const std::string& dir, int expected_count) {
  minikv::DB* db = nullptr;
  const minikv::Status open = minikv::DB::Open(TestOptions(), dir, &db);
  minikv::test::Log("  Open: " + open.ToString());
  CHECK_OK(open);
  if (!open.ok()) {
    return;
  }
  for (int i = 1; i <= 6; ++i) {
    const std::string key = "k" + std::to_string(i);
    std::string value;
    const minikv::Status s = db->Get({}, key, &value);
    minikv::test::Log("  " + key + ": " + s.ToString() +
                      (s.ok() ? " value=" + value : ""));
    if (i <= expected_count) {
      CHECK_OK_QUIET(s);
      if (s.ok()) {
        CHECK_EQ_QUIET(value, "v" + std::to_string(i));
      }
    } else {
      CHECK(s.IsNotFound());
    }
  }
  CHECK_OK(db->Close());
  delete db;
}

void CheckCorruption(const std::string& dir) {
  minikv::DB* db = nullptr;
  const minikv::Status s = minikv::DB::Open(TestOptions(), dir, &db);
  minikv::test::Log("  Open: " + s.ToString());
  CHECK(s.IsCorruption());
  CHECK(db == nullptr);
  if (db) {
    db->Close().ok();
    delete db;
  }
}

void TestPhysicalBoundaries(const std::string& root) {
  const std::string source = root + "/six_original";
  MakeSixWriteFixture(source);
  const std::string original = ReadBytes(source + "/000001.log");
  const auto offsets = RecordOffsets(original);
  CHECK_EQ(offsets.size(), size_t(6));
  if (offsets.size() != 6) {
    return;
  }
  minikv::test::Log("  WAL bytes=" + std::to_string(original.size()) +
                    " record3=" + std::to_string(offsets[2]) +
                    " record6=" + std::to_string(offsets[5]));

  auto run = [&](const std::string& name, const std::string& bytes, int keys,
                 bool corruption) {
    minikv::test::LogStep(name + " WAL bytes=" + std::to_string(bytes.size()));
    const std::string dir = root + "/" + name;
    CopyDb(source, dir);
    WriteBytes(dir + "/000001.log", bytes);
    if (corruption) {
      CheckCorruption(dir);
    } else {
      CheckSixKeys(dir, keys);
    }
  };

  run("full_control", original, 6, false);
  run("tail_header_1", original.substr(0, offsets[5] + 1), 5, false);
  run("tail_header_7", original.substr(0, offsets[5] + 7), 5, false);
  run("tail_payload_short", original.substr(0, offsets[5] + 8 + 3), 5, false);
  std::string middle_flip = original;
  middle_flip[offsets[2] + 8 + 2] ^= 1;
  run("middle_crc_flip", middle_flip, 0, true);
  run("tail_garbage_7", original + std::string(7, 'x'), 6, false);
  std::string too_large(8, '\0');
  minikv::EncodeFixed32(&too_large[4], 64 * 1024 * 1024 + 1);
  run("tail_length_over_limit", original + too_large, 0, true);
  std::string short_body(8, '\0');
  minikv::EncodeFixed32(&short_body[4], 10);
  run("tail_full_header_short_body", original + short_body + "abc", 6, false);
  std::string bad_crc(8, '\0');
  minikv::EncodeFixed32(&bad_crc[4], 1);
  run("tail_complete_bad_crc", original + bad_crc + "x", 0, true);
}

void MakeBatchFixture(const std::string& dir, size_t* second_offset) {
  ResetDir(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(TestOptions(), dir, &db));
  CHECK_OK(db->Close());
  delete db;

  std::unique_ptr<minikv::WritableFile> file;
  CHECK_OK(minikv::Env::Default()->NewWritableFile(dir + "/000001.log", &file));
  minikv::WalWriter writer(std::move(file));
  minikv::WriteBatch initial;
  initial.SetSequence(1);
  initial.Put("a", "old");
  initial.Put("b", "keep");
  CHECK_OK(writer.AddRecord(initial.Contents()));
  *second_offset = fs::file_size(dir + "/000001.log");
  minikv::WriteBatch changed;
  changed.SetSequence(3);
  changed.Put("a", "new");
  changed.Delete("b");
  changed.Put("c", "added");
  CHECK_OK(writer.AddRecord(changed.Contents()));
  CHECK_OK(writer.Sync());
  CHECK_OK(writer.Close());
}

void CheckBatch(const std::string& dir, bool changed) {
  minikv::DB* db = nullptr;
  const auto s = minikv::DB::Open(TestOptions(), dir, &db);
  minikv::test::Log("  Open: " + s.ToString());
  CHECK_OK(s);
  if (!s.ok()) {
    return;
  }
  std::string value;
  CHECK_OK(db->Get({}, "a", &value));
  CHECK_EQ(value, changed ? std::string("new") : std::string("old"));
  const auto b = db->Get({}, "b", &value);
  if (changed) {
    CHECK(b.IsNotFound());
  } else {
    CHECK_OK(b);
    CHECK_EQ(value, std::string("keep"));
  }
  const auto c = db->Get({}, "c", &value);
  if (changed) {
    CHECK_OK(c);
    CHECK_EQ(value, std::string("added"));
  } else {
    CHECK(c.IsNotFound());
  }
  CHECK_OK(db->Close());
  delete db;
}

void TestBatchRecovery(const std::string& root) {
  const std::string source = root + "/batch_original";
  size_t second = 0;
  MakeBatchFixture(source, &second);
  const std::string bytes = ReadBytes(source + "/000001.log");
  minikv::test::Log("  batch WAL bytes=" + std::to_string(bytes.size()) +
                    " second_record=" + std::to_string(second));
  const std::string full = root + "/batch_complete";
  CopyDb(source, full);
  CheckBatch(full, true);
  const std::string partial = root + "/batch_partial";
  CopyDb(source, partial);
  WriteBytes(partial + "/000001.log", bytes.substr(0, second + 8 + 15));
  CheckBatch(partial, false);
  const std::string corrupt = root + "/batch_crc_error";
  CopyDb(source, corrupt);
  std::string flipped = bytes;
  flipped[second + 8 + 15] ^= 1;
  WriteBytes(corrupt + "/000001.log", flipped);
  CheckCorruption(corrupt);
  const std::string malformed = root + "/batch_bad_count_valid_crc";
  CopyDb(source, malformed);
  std::string changed_count = bytes;
  minikv::EncodeFixed32(&changed_count[second + 8 + 8], 4);
  const uint32_t length =
      minikv::DecodeFixed32(changed_count.data() + second + 4);
  const uint32_t crc =
      minikv::crc32c::Value(changed_count.data() + second + 4, 4 + length);
  minikv::EncodeFixed32(&changed_count[second], minikv::crc32c::Mask(crc));
  WriteBytes(malformed + "/000001.log", changed_count);
  CheckCorruption(malformed);
}

}  // 命名空间

int main() {
  minikv::test::LogSection("WAL physical and WriteBatch recovery boundaries");
  const std::string root = "testdata/wal_boundaries";
  fs::create_directories("testdata");
  ResetDir(root);
  TestPhysicalBoundaries(root);
  TestBatchRecovery(root);
  return minikv::test::Report("test_wal_boundaries");
}
