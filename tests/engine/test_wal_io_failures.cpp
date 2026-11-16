#include <memory>
#include <string>

#include "engine/wal.h"
#include "tests/testharness.h"

namespace {

struct State {
  int appends = 0;
  int flushes = 0;
  int syncs = 0;
  int closes = 0;
  int fail_append_at = 0;
  bool fail_flush = false;
  bool fail_sync = false;
};

class FaultFile : public minikv::WritableFile {
 public:
  explicit FaultFile(State* state) : state_(state) {}
  minikv::Status Append(const minikv::Slice&) override {
    ++state_->appends;
    if (state_->appends == state_->fail_append_at) {
      return minikv::Status::IOError("injected append");
    }
    return minikv::Status::OK();
  }
  minikv::Status Flush() override {
    ++state_->flushes;
    if (state_->fail_flush) {
      return minikv::Status::IOError("injected flush");
    }
    return minikv::Status::OK();
  }
  minikv::Status Sync() override {
    ++state_->syncs;
    if (state_->fail_sync) {
      return minikv::Status::IOError("injected fsync");
    }
    return minikv::Status::OK();
  }
  minikv::Status Close() override {
    ++state_->closes;
    return minikv::Status::OK();
  }

 private:
  State* state_;
};

void RunAppendCase(int failing_call, int expected_appends) {
  State state;
  state.fail_append_at = failing_call;
  minikv::WalWriter writer(std::make_unique<FaultFile>(&state));
  const auto status = writer.AddRecord("payload");
  minikv::test::Log("  append failure at call " + std::to_string(failing_call) +
                    ": " + status.ToString());
  CHECK(status.IsIOError());
  CHECK_EQ(state.appends, expected_appends);
  CHECK_EQ(state.flushes, 0);
  CHECK_EQ(state.syncs, 0);
  CHECK_OK(writer.Close());
}

}  // 命名空间

int main() {
  minikv::test::LogSection("WAL I/O failure propagation");
  minikv::test::LogStep("header append fails before payload");
  RunAppendCase(1, 1);
  minikv::test::LogStep("payload append fails after header");
  RunAppendCase(2, 2);
  {
    State state;
    state.fail_flush = true;
    minikv::WalWriter writer(std::make_unique<FaultFile>(&state));
    const auto status = writer.AddRecord("payload");
    minikv::test::Log("  flush failure: " + status.ToString());
    CHECK(status.IsIOError());
    CHECK_EQ(state.appends, 2);
    CHECK_EQ(state.flushes, 1);
    CHECK_EQ(state.syncs, 0);
    CHECK_OK(writer.Close());
  }
  {
    State state;
    state.fail_sync = true;
    minikv::WalWriter writer(std::make_unique<FaultFile>(&state));
    CHECK_OK(writer.AddRecord("payload"));
    const auto status = writer.Sync();
    minikv::test::Log("  fsync failure: " + status.ToString());
    CHECK(status.IsIOError());
    CHECK_EQ(state.appends, 2);
    CHECK_EQ(state.flushes, 1);
    CHECK_EQ(state.syncs, 1);
    CHECK_OK(writer.Close());
  }
  return minikv::test::Report("test_wal_io_failures");
}
