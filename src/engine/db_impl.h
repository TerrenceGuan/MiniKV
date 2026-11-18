#pragma once

#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "engine/memtable.h"
#include "engine/table.h"
#include "engine/version_edit.h"
#include "engine/wal.h"
#include "engine/write_batch.h"
#include "env.h"
#include "minikv/db.h"

namespace minikv {

class DBImpl : public DB {
 public:
  DBImpl(const Options& options, std::string dbname);
  ~DBImpl() override;

  Status Open();

  Status Put(const WriteOptions& options, const Slice& key,
             const Slice& value) override;
  Status Delete(const WriteOptions& options, const Slice& key) override;
  Status Get(const ReadOptions& options, const Slice& key,
             std::string* value) override;
  Status Close() override;

  void WaitForBackgroundForTest();
  void SetBackgroundPausedForTest(bool paused);
  void SetBackgroundHookForTest(std::function<void(const char*)> hook);
  size_t SstCountForTest() const;
  uint64_t CompactionCountForTest() const;
  size_t WaitingWritersForTest() const;
  void SetApplyFailureForTest(size_t after_writers);
  struct GroupStats {
    uint64_t groups = 0;
    uint64_t writers = 0;
    uint64_t max_writers = 0;
    uint64_t deadline_seals = 0;
  };
  GroupStats GroupStatsForTest() const;
  void SetGetRegisteredHookForTest(std::function<void()> hook);
  size_t ActiveGetsForTest() const;
  bool GetAdmissionClosedForTest() const;

 private:
  Status Recover();
  Status Write(const WriteOptions& options, WriteBatch* updates);
  struct PendingWriter {
    WriteBatch* updates = nullptr;
    bool sync = false;
    size_t wal_bytes = 0;
    Status result;
    bool done = false;
  };
  Status ExecuteGroup(const std::vector<PendingWriter*>& group,
                      bool sync_required, bool* storage_error);
  Status MakeRoomForWrite(std::unique_lock<std::mutex>& lock);
  Status FlushImmTable(std::unique_lock<std::mutex>& lock);
  Status CompactSizeTiered(std::unique_lock<std::mutex>& lock);
  bool NeedCompactionLocked() const;
  void BackgroundThreadMain();
  void MaybeScheduleBackgroundWork();
  Status RotateMemTableLog(uint64_t new_log_number);
  Status PersistManifest();
  Status PersistManifestWithTables(const std::vector<uint64_t>& table_numbers,
                                   uint64_t prev_log_number,
                                   ManifestSaveOutcome* outcome = nullptr);
  Status GetFromTables(const Slice& user_key, std::string* value);
  class GetRegistration {
   public:
    explicit GetRegistration(DBImpl* db) : db_(db) {}
    GetRegistration(const GetRegistration&) = delete;
    GetRegistration& operator=(const GetRegistration&) = delete;
    ~GetRegistration();

   private:
    DBImpl* db_;
  };

  const Options options_;
  const std::string dbname_;
  Env* env_;

  mutable std::mutex mutex_;
  std::condition_variable cv_;

  // 协调器状态与存储状态分离；持有 writers_mutex_ 时不得等待存储，
  // 已封口组的 Leader 改在 mutex_ 下运行。
  mutable std::mutex writers_mutex_;
  std::condition_variable writers_cv_;
  std::deque<PendingWriter*> waiting_writers_;
  bool leader_active_ = false;
  bool group_executing_ = false;
  bool closing_ = false;
  size_t active_writers_ = 0;
  size_t active_gets_ = 0;  // Protected by writers_mutex_.
  std::function<void()> get_registered_hook_for_test_;
  GroupStats group_stats_;
  Status coordinator_error_;
  std::mutex close_call_mutex_;
  Status close_result_;
  size_t apply_failure_after_for_test_ = static_cast<size_t>(-1);

  MemTable* mem_ = nullptr;
  MemTable* imm_ = nullptr;
  std::unique_ptr<WalWriter> log_;
  SequenceNumber last_sequence_ = 0;
  uint64_t log_number_ = 1;
  uint64_t prev_log_number_ = 0;
  uint64_t next_file_number_ = 2;
  std::vector<std::unique_ptr<Table>> tables_;  // 旧 → 新

  bool closed_ = true;
  bool shutting_down_ = false;
  bool bg_work_scheduled_ = false;
  bool bg_paused_for_test_ = false;
  std::function<void(const char*)> bg_hook_for_test_;
  uint64_t compaction_count_ = 0;
  Status bg_error_;
  std::thread bg_thread_;
};

}  // 命名空间 minikv
