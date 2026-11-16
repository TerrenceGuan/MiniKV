#include <string>

#include "engine/coding.h"
#include "engine/dbformat.h"
#include "engine/memtable.h"
#include "engine/write_batch.h"
#include "tests/testharness.h"

namespace {

class CountingHandler : public minikv::WriteBatch::Handler {
 public:
  void Put(const minikv::Slice&, const minikv::Slice&) override {
    ++calls;
  }
  void Delete(const minikv::Slice&) override {
    ++calls;
  }
  int calls = 0;
};

void CheckNoPartialApply(const minikv::WriteBatch& batch,
                         const std::string& label) {
  minikv::test::LogStep(label);
  minikv::MemTable* mem = new minikv::MemTable();
  mem->Ref();
  const size_t initial_memory = mem->ApproximateMemoryUsage();
  CountingHandler handler;
  const auto validation = batch.Validate();
  CHECK(validation.IsCorruption());
  const auto iterated = batch.Iterate(&handler);
  CHECK(iterated.IsCorruption());
  CHECK_EQ(handler.calls, 0);
  const auto inserted = batch.InsertInto(mem);
  CHECK(inserted.IsCorruption());
  std::string value;
  minikv::LookupKey key("a", minikv::kMaxSequenceNumber);
  CHECK(mem->Get(key, &value).IsNotFound());
  CHECK_EQ(mem->ApproximateMemoryUsage(), initial_memory);
  mem->Unref();
}

}  // 命名空间

int main() {
  minikv::test::LogSection(
      "WriteBatch validates before any handler or MemTable mutation");

  minikv::WriteBatch first;
  first.SetSequence(1);
  first.Put("a", "one");
  CHECK_OK(first.Validate());

  minikv::WriteBatch two = first;
  two.Delete("b");
  CHECK_OK(two.Validate());

  std::string bad_count = two.Contents().ToString();
  minikv::EncodeFixed32(&bad_count[8], 3);
  minikv::WriteBatch count_batch;
  count_batch.SetContents(bad_count);
  CheckNoPartialApply(count_batch, "count exceeds decoded operations");

  std::string extra_operation = two.Contents().ToString();
  minikv::EncodeFixed32(&extra_operation[8], 1);
  minikv::WriteBatch extra_batch;
  extra_batch.SetContents(extra_operation);
  CheckNoPartialApply(extra_batch, "decoded operations exceed count");

  std::string bad_tag = two.Contents().ToString();
  bad_tag[first.Contents().size()] = static_cast<char>(0x7f);
  minikv::WriteBatch tag_batch;
  tag_batch.SetContents(bad_tag);
  CheckNoPartialApply(tag_batch, "invalid second tag");

  std::string truncated_value = first.Contents().ToString();
  truncated_value.pop_back();
  minikv::WriteBatch truncated_batch;
  truncated_batch.SetContents(truncated_value);
  CheckNoPartialApply(truncated_batch, "truncated value");

  std::string too_short(5, 'x');
  minikv::WriteBatch short_batch;
  short_batch.SetContents(too_short);
  CheckNoPartialApply(short_batch, "short header");

  minikv::WriteBatch overflow_start = first;
  overflow_start.SetSequence(minikv::kMaxSequenceNumber + 1);
  CheckNoPartialApply(overflow_start, "sequence exceeds 56-bit tag");

  minikv::WriteBatch overflow_range = two;
  overflow_range.SetSequence(minikv::kMaxSequenceNumber);
  CheckNoPartialApply(overflow_range, "batch range exceeds 56-bit tag");

  minikv::WriteBatch zero_sequence = first;
  zero_sequence.SetSequence(0);
  CheckNoPartialApply(zero_sequence, "nonempty batch with sequence zero");

  minikv::test::LogStep("valid batch applies all operations");
  minikv::MemTable* mem = new minikv::MemTable();
  mem->Ref();
  CHECK_OK(two.InsertInto(mem));
  std::string value;
  minikv::LookupKey key("a", minikv::kMaxSequenceNumber);
  CHECK_OK(mem->Get(key, &value));
  CHECK_EQ(value, std::string("one"));
  minikv::LookupKey deleted("b", minikv::kMaxSequenceNumber);
  const auto status = mem->Get(deleted, &value);
  CHECK(status.IsNotFound());
  CHECK_EQ(status.message(), std::string("deleted"));
  mem->Unref();

  minikv::WriteBatch max_single = first;
  max_single.SetSequence(minikv::kMaxSequenceNumber);
  CHECK_OK(max_single.Validate());

  return minikv::test::Report("test_write_batch_validation");
}
