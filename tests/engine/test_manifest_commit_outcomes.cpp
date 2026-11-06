#include "engine/version_edit.h"
#include "tests/testharness.h"

#include <filesystem>
#include <memory>
#include <string>

namespace fs = std::filesystem;
namespace {

enum class Fault {
  kNone,
  kCreate,
  kAppend,
  kSync,
  kClose,
  kRename,
  kSyncDir,
};

class FaultWritableFile : public minikv::WritableFile {
 public:
  FaultWritableFile(std::unique_ptr<minikv::WritableFile> delegate, Fault fault)
      : delegate_(std::move(delegate)), fault_(fault) {}

  minikv::Status Append(const minikv::Slice& data) override {
    if (fault_ == Fault::kAppend)
      return minikv::Status::IOError("injected MANIFEST append");
    return delegate_->Append(data);
  }

  minikv::Status Flush() override { return delegate_->Flush(); }

  minikv::Status Sync() override {
    if (fault_ == Fault::kSync)
      return minikv::Status::IOError("injected MANIFEST fsync");
    return delegate_->Sync();
  }

  minikv::Status Close() override {
    const auto actual = delegate_->Close();
    if (fault_ == Fault::kClose)
      return minikv::Status::IOError("injected MANIFEST close");
    return actual;
  }

 private:
  std::unique_ptr<minikv::WritableFile> delegate_;
  Fault fault_;
};

class FaultEnv : public minikv::Env {
 public:
  explicit FaultEnv(Fault fault)
      : delegate_(minikv::Env::Default()), fault_(fault) {}

  minikv::Status NewSequentialFile(
      const std::string& path,
      std::unique_ptr<minikv::SequentialFile>* result) override {
    return delegate_->NewSequentialFile(path, result);
  }
  minikv::Status NewRandomAccessFile(
      const std::string& path,
      std::unique_ptr<minikv::RandomAccessFile>* result) override {
    return delegate_->NewRandomAccessFile(path, result);
  }
  minikv::Status NewWritableFile(
      const std::string& path,
      std::unique_ptr<minikv::WritableFile>* result) override {
    if (fault_ == Fault::kCreate)
      return minikv::Status::IOError("injected MANIFEST.tmp create");
    std::unique_ptr<minikv::WritableFile> file;
    auto s = delegate_->NewWritableFile(path, &file);
    if (s.ok()) result->reset(new FaultWritableFile(std::move(file), fault_));
    return s;
  }
  minikv::Status NewAppendableFile(
      const std::string& path,
      std::unique_ptr<minikv::WritableFile>* result) override {
    return delegate_->NewAppendableFile(path, result);
  }
  bool FileExists(const std::string& path) override {
    return delegate_->FileExists(path);
  }
  minikv::Status GetFileSize(const std::string& path,
                             uint64_t* size) override {
    return delegate_->GetFileSize(path, size);
  }
  minikv::Status TruncateFile(const std::string& path,
                              uint64_t size) override {
    return delegate_->TruncateFile(path, size);
  }
  minikv::Status RenameFile(const std::string& src,
                            const std::string& dst) override {
    if (fault_ == Fault::kRename)
      return minikv::Status::IOError("injected MANIFEST rename");
    return delegate_->RenameFile(src, dst);
  }
  minikv::Status SyncDir(const std::string& dirname) override {
    if (fault_ == Fault::kSyncDir)
      return minikv::Status::IOError("injected MANIFEST directory fsync");
    return delegate_->SyncDir(dirname);
  }
  minikv::Status DeleteFile(const std::string& path) override {
    return delegate_->DeleteFile(path);
  }
  minikv::Status CreateDir(const std::string& path) override {
    return delegate_->CreateDir(path);
  }
  bool FileIsDirectory(const std::string& path) override {
    return delegate_->FileIsDirectory(path);
  }

 private:
  minikv::Env* delegate_;
  Fault fault_;
};

minikv::VersionEdit OldEdit() {
  minikv::VersionEdit edit;
  edit.next_file_number = 3;
  edit.last_sequence = 7;
  edit.log_number = 1;
  edit.prev_log_number = 0;
  edit.sst_numbers = {2};
  return edit;
}

minikv::VersionEdit NewEdit() {
  minikv::VersionEdit edit;
  edit.next_file_number = 5;
  edit.last_sequence = 9;
  edit.log_number = 3;
  edit.prev_log_number = 1;
  edit.sst_numbers = {2, 4};
  return edit;
}

void CheckCase(const std::string& name, Fault fault, bool after_rename) {
  const std::string dir = "testdata/manifest_commit_" + name;
  fs::remove_all(dir);
  fs::create_directories(dir);
  minikv::Env* real = minikv::Env::Default();
  CHECK_OK(minikv::SaveManifest(real, dir, OldEdit()));

  FaultEnv env(fault);
  minikv::ManifestSaveOutcome outcome =
      minikv::ManifestSaveOutcome::kInstalled;
  const auto status = minikv::SaveManifest(&env, dir, NewEdit(), &outcome);
  minikv::test::Log("  " + name + ": " + status.ToString());
  if (fault == Fault::kNone) {
    CHECK_OK(status);
    CHECK(outcome == minikv::ManifestSaveOutcome::kInstalled);
  } else {
    CHECK(status.IsIOError());
    CHECK(outcome == (after_rename || fault == Fault::kRename
                         ? minikv::ManifestSaveOutcome::kIndeterminate
                         : minikv::ManifestSaveOutcome::kNotInstalled));
  }

  minikv::VersionEdit visible;
  bool found = false;
  CHECK_OK(minikv::LoadManifest(real, dir, &visible, &found));
  CHECK(found);
  const auto expected = after_rename || fault == Fault::kNone
                            ? NewEdit() : OldEdit();
  CHECK_EQ(visible.log_number, expected.log_number);
  CHECK_EQ(visible.prev_log_number, expected.prev_log_number);
  CHECK_EQ(visible.sst_numbers.size(), expected.sst_numbers.size());
}

}  // namespace

int main() {
  minikv::test::LogSection("MANIFEST commit outcome classification");
  fs::create_directories("testdata");
  CheckCase("success", Fault::kNone, false);
  CheckCase("create", Fault::kCreate, false);
  CheckCase("append", Fault::kAppend, false);
  CheckCase("sync", Fault::kSync, false);
  CheckCase("close", Fault::kClose, false);
  CheckCase("rename", Fault::kRename, false);
  CheckCase("sync_dir", Fault::kSyncDir, true);
  return minikv::test::Report("test_manifest_commit_outcomes");
}
