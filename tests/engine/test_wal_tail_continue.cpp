#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

#include "engine/coding.h"
#include "minikv/db.h"
#include "tests/testharness.h"

namespace fs = std::filesystem;
namespace {

minikv::Options Options() {
  minikv::Options o;
  o.sync = true;
  o.write_buffer_size = 1024 * 1024;
  o.disable_auto_compaction = true;
  return o;
}

std::string ReadBytes(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(in), {});
}

void Run(const std::string& name, size_t tail_bytes) {
  const std::string dir = "testdata/wal_tail_continue_" + name;
  fs::remove_all(dir);
  fs::create_directories(dir);
  minikv::DB* db = nullptr;
  CHECK_OK(minikv::DB::Open(Options(), dir, &db));
  CHECK_OK(db->Put({}, "before", "first"));
  CHECK_OK(db->Put({}, "lost-tail", "second"));
  CHECK_OK(db->Close());
  delete db;

  const std::string path = dir + "/000001.log";
  const std::string bytes = ReadBytes(path);
  CHECK(bytes.size() >= 8);
  if (bytes.size() < 8) {
    return;
  }
  const size_t first_end = 8 + minikv::DecodeFixed32(bytes.data() + 4);
  CHECK(first_end + 8 < bytes.size());
  if (first_end + 8 >= bytes.size()) {
    return;
  }
  const size_t cutoff = first_end + tail_bytes;
  CHECK(cutoff < bytes.size());
  fs::resize_file(path, cutoff);
  minikv::test::Log("  " + name + " original=" + std::to_string(bytes.size()) +
                    " first_end=" + std::to_string(first_end) +
                    " cutoff=" + std::to_string(cutoff));

  db = nullptr;
  const auto first_open = minikv::DB::Open(Options(), dir, &db);
  minikv::test::Log("  first Open: " + first_open.ToString());
  CHECK_OK(first_open);
  if (!first_open.ok()) {
    return;
  }
  std::string value;
  CHECK_OK(db->Get({}, "before", &value));
  CHECK_EQ(value, std::string("first"));
  CHECK(db->Get({}, "lost-tail", &value).IsNotFound());
  const auto put = db->Put({}, "after", "survives");
  minikv::test::Log("  Put after recovery: " + put.ToString());
  CHECK_OK(put);
  CHECK_OK(db->Close());
  delete db;

  db = nullptr;
  const auto second_open = minikv::DB::Open(Options(), dir, &db);
  minikv::test::Log("  second Open: " + second_open.ToString());
  CHECK_OK(second_open);
  if (!second_open.ok()) {
    return;
  }
  CHECK_OK(db->Get({}, "before", &value));
  CHECK_EQ(value, std::string("first"));
  CHECK(db->Get({}, "lost-tail", &value).IsNotFound());
  CHECK_OK(db->Get({}, "after", &value));
  CHECK_EQ(value, std::string("survives"));
  CHECK_OK(db->Close());
  delete db;
}

}  // 命名空间

int main() {
  minikv::test::LogSection("WAL truncated tail followed by new writes");
  fs::create_directories("testdata");
  minikv::test::LogStep("partial header then Put and second Open");
  Run("partial_header", 1);
  minikv::test::LogStep("seven-byte header then Put and second Open");
  Run("header_7", 7);
  minikv::test::LogStep(
      "complete header and partial body then Put and second Open");
  Run("partial_body", 8 + 4);
  return minikv::test::Report("test_wal_tail_continue");
}
