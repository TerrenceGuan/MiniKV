#include "engine/db_impl.h"

#include "engine/compaction.h"
#include "engine/dbformat.h"
#include "engine/filename.h"
#include "engine/table.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <exception>
#include <limits>
#include <new>
#include <set>

namespace minikv {

DBImpl::DBImpl(const Options& options, std::string dbname)
    : options_(options),
      dbname_(std::move(dbname)),
      env_(Env::Default()) {}

DBImpl::~DBImpl() {
  if (!closed_) {
    Close().ok();
  }
}

Status DBImpl::PersistManifest() {
  // 普通状态变更沿用当前 tables_；flush / compaction 则用下面的显式列表先提交新视图。
  std::vector<uint64_t> numbers;
  numbers.reserve(tables_.size());
  for (const auto& t : tables_) {
    numbers.push_back(t->number());
  }
  return PersistManifestWithTables(numbers, prev_log_number_);
}

Status DBImpl::PersistManifestWithTables(
    const std::vector<uint64_t>& table_numbers, uint64_t prev_log_number,
    ManifestSaveOutcome* outcome) {
  // 先把“下一版文件集合”写进 MANIFEST，再更新内存中的 tables_，避免恢复时看见半套文件。
  VersionEdit edit;
  edit.next_file_number = next_file_number_;
  edit.last_sequence = last_sequence_;
  edit.log_number = log_number_;
  edit.prev_log_number = prev_log_number;
  edit.sst_numbers = table_numbers;
  ManifestSaveOutcome ignored;
  return SaveManifest(env_, dbname_, edit, outcome != nullptr ? outcome : &ignored);
}

Status DBImpl::RotateMemTableLog(uint64_t new_log_number) {
  // 旧 mem_ 尚未成为 SST，因此先同步并关闭它的 WAL，保证切换后旧数据仍可恢复。
  const uint64_t old_log_number = log_number_;
  if (log_) {
    Status s = log_->Sync();
    if (!s.ok()) {
      return s;
    }
    s = log_->Close();
    if (!s.ok()) {
      return s;
    }
    log_.reset();
  }

  log_number_ = new_log_number;
  std::unique_ptr<WritableFile> file;
  Status s = env_->NewWritableFile(LogFileName(dbname_, log_number_), &file);
  if (!s.ok()) {
    return s;
  }
  log_.reset(new WalWriter(std::move(file)));
  // Persist the new WAL name before MANIFEST can reference it. A later
  // MANIFEST directory sync alone does not establish this ordering if it fails.
  s = log_->Sync();
  if (!s.ok()) return s;
  s = env_->SyncDir(dbname_);
  if (!s.ok()) return s;
  prev_log_number_ = old_log_number;
  // 先公布“当前 WAL + 前一个 WAL”；只有 flush 安装 SST 后，前一个 WAL 才能退役。
  return PersistManifest();
}

Status DBImpl::Open() {
  if (options_.write_buffer_size == 0) {
    return Status::InvalidArgument("write_buffer_size must be greater than zero");
  }
  if (!options_.disable_auto_compaction && options_.compaction_trigger < 2) {
    return Status::InvalidArgument("compaction_trigger must be at least two");
  }
  if (options_.group_commit_max_writers == 0 ||
      options_.group_commit_max_bytes == 0 ||
      options_.group_commit_wait_us >
          static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
    return Status::InvalidArgument("invalid group commit limits");
  }
  if (env_->FileExists(dbname_) && env_->FileIsDirectory(dbname_)) {
    if (options_.error_if_exists) {
      return Status::InvalidArgument("database already exists: " + dbname_);
    }
  } else {
    if (!options_.create_if_missing) {
      return Status::InvalidArgument("database missing: " + dbname_);
    }
    Status s = env_->CreateDir(dbname_);
    if (!s.ok()) {
      return s;
    }
  }

  // 先建立可回放的内存表，再从 MANIFEST / WAL 恢复旧状态。
  mem_ = new MemTable();
  mem_->Ref();

  Status s = Recover();
  if (!s.ok()) {
    mem_->Unref();
    mem_ = nullptr;
    return s;
  }

  std::unique_ptr<WritableFile> file;
  s = env_->NewAppendableFile(LogFileName(dbname_, log_number_), &file);
  if (!s.ok()) {
    mem_->Unref();
    mem_ = nullptr;
    return s;
  }
  log_.reset(new WalWriter(std::move(file)));

  // MANIFEST 还引用 prev WAL，说明上次可能在 flush 提交中途退出；Recover 已重放两份日志。
  // 先把恢复出的数据 flush 并清掉这个槽位，再接收新写入，避免下一次轮换覆盖 prev WAL 编号。
  if (prev_log_number_ != 0 && mem_->ApproximateMemoryUsage() > 0) {
    imm_ = mem_;
    mem_ = new MemTable();
    mem_->Ref();
    std::unique_lock<std::mutex> lock(mutex_);
    s = FlushImmTable(lock);
    if (!s.ok()) {
      mem_->Unref();
      mem_ = nullptr;
      imm_->Unref();
      imm_ = nullptr;
      return s;
    }
  }

  closed_ = false;
  shutting_down_ = false;
  bg_thread_ = std::thread(&DBImpl::BackgroundThreadMain, this);
  return Status::OK();
}

Status DBImpl::Recover() {
  // MANIFEST 是恢复入口：先恢复文件集合和序列号基线，再补回尚未进 SST 的 WAL 写入。
  VersionEdit edit;
  bool found = false;
  Status s = LoadManifest(env_, dbname_, &edit, &found);
  if (!s.ok()) {
    return s;
  }

  if (found) {
    if (edit.last_sequence > (std::numeric_limits<uint64_t>::max() >> 8)) {
      return Status::Corruption("MANIFEST sequence exceeds internal key limit");
    }
    next_file_number_ = std::max<uint64_t>(edit.next_file_number, 2);
    last_sequence_ = edit.last_sequence;
    log_number_ = std::max<uint64_t>(edit.log_number, 1);
    prev_log_number_ = edit.prev_log_number;
    for (uint64_t n : edit.sst_numbers) {
      std::unique_ptr<Table> table;
      s = Table::Open(env_, TableFileName(dbname_, n), &table);
      if (!s.ok()) {
        return s;
      }
      table->set_number(n);
      tables_.push_back(std::move(table));
    }
  } else {
    next_file_number_ = 2;
    log_number_ = 1;
    last_sequence_ = 0;
    // A fresh MANIFEST must never name a WAL that has not been made durable.
    // No Open could have succeeded without a MANIFEST, so a leftover WAL in
    // this branch is an uncommitted bootstrap artifact and may be replaced.
    std::unique_ptr<WritableFile> bootstrap_file;
    s = env_->NewWritableFile(LogFileName(dbname_, log_number_),
                              &bootstrap_file);
    if (!s.ok()) return s;
    WalWriter bootstrap(std::move(bootstrap_file));
    s = bootstrap.Sync();
    if (!s.ok()) return s;
    s = bootstrap.Close();
    if (!s.ok()) return s;
    s = env_->SyncDir(dbname_);
    if (!s.ok()) return s;
    s = PersistManifest();
    if (!s.ok()) {
      return s;
    }
  }

  // MANIFEST 记录的序号可能早于 WAL 尾部；取重放到的最大值，避免重启后复用序号。
  SequenceNumber max_seq = last_sequence_;
  SequenceNumber replayed_end = 0;
  // WAL records must follow every version already installed in SST files.
  // MANIFEST last_sequence is not this lower bound: it can include writes in
  // the active WAL that arrived while an older MemTable was being flushed.
  for (const auto& table : tables_) {
    std::unique_ptr<Table::Iterator> it(table->NewIterator());
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const Slice key = it->key();
      if (key.size() < 8) return Status::Corruption("short SST internal key");
      const SequenceNumber seq =
          DecodeFixed64(key.data() + key.size() - 8) >> 8;
      if (seq == 0) return Status::Corruption("zero SST sequence");
      replayed_end = std::max(replayed_end, seq);
    }
    if (!it->status().ok()) return it->status();
  }

  std::vector<uint64_t> logs;
  // flush 提交前旧 WAL 仍是恢复来源；按旧到新的顺序重放前一份和当前 WAL。
  if (prev_log_number_ != 0) {
    logs.push_back(prev_log_number_);
  }
  logs.push_back(log_number_);
  for (uint64_t number : logs) {
    const std::string log_path = LogFileName(dbname_, number);
    if (!env_->FileExists(log_path)) {
      // Both current and previous WALs are MANIFEST references. Recreating
      // either as empty can turn lost acknowledged writes into a silent OK.
      return Status::Corruption(number == prev_log_number_
          ? "referenced previous WAL is missing"
          : "referenced current WAL is missing");
    }

    std::unique_ptr<SequentialFile> file;
    s = env_->NewSequentialFile(log_path, &file);
    if (!s.ok()) return s;
    WalReader reader(std::move(file));
    Slice record;
    std::string scratch;
    while (true) {
      Status read_status;
      if (!reader.ReadRecord(&record, &scratch, &read_status)) {
        // 正常 EOF 或可忽略的尾部截断结束重放；校验/IO 错误则不能悄悄继续。
        if (!read_status.ok()) return read_status;
        break;
      }
      WriteBatch batch;
      batch.SetContents(record);
      s = batch.Validate();
      if (!s.ok()) return s;
      if (batch.Count() > 0) {
        const SequenceNumber first = batch.Sequence();
        const SequenceNumber limit = std::numeric_limits<uint64_t>::max() >> 8;
        if (first == 0 || first > limit ||
            batch.Count() - 1 > limit - first ||
            first <= replayed_end) {
          return Status::Corruption("WAL sequence overlap or out of range");
        }
      }
      // WAL payload 本身就是 WriteBatch 编码；重放时直接插回恢复用 MemTable。
      s = batch.InsertInto(mem_);
      if (!s.ok()) return s;
      if (batch.Count() > 0) {
        const SequenceNumber end_seq =
            batch.Sequence() + static_cast<SequenceNumber>(batch.Count()) - 1;
        replayed_end = end_seq;
        max_seq = std::max(max_seq, end_seq);
      }
    }
    // A partial tail is a valid recovery boundary, but appending behind it
    // would hide later complete records on the next Open.
    if (number == log_number_ && reader.truncated_tail()) {
      s = env_->TruncateFile(log_path, reader.complete_offset());
      if (!s.ok()) return s;
    }
  }

  last_sequence_ = max_seq;
  return Status::OK();
}

void DBImpl::MaybeScheduleBackgroundWork() {
  if (shutting_down_ || !bg_error_.ok()) {
    return;
  }
  const bool need =
      (imm_ != nullptr) || NeedCompactionLocked();
  if (need) {
    // 这里只发出调度信号；实际 I/O 由后台线程完成。
    bg_work_scheduled_ = true;
    cv_.notify_all();
  }
}

bool DBImpl::NeedCompactionLocked() const {
  if (options_.disable_auto_compaction) {
    return false;
  }
  std::vector<size_t> inputs;
  return PickSizeTieredCompaction(tables_, options_.compaction_trigger, &inputs);
}

void DBImpl::BackgroundThreadMain() {
  std::unique_lock<std::mutex> lock(mutex_);
  while (true) {
    // 通知可能合并成一个布尔标志；醒来后按当前状态重新判断实际待办。
    while (!shutting_down_ &&
           (!bg_work_scheduled_ || !bg_error_.ok())) {
      cv_.wait(lock);
    }
    // A failed/indeterminate version install is terminal for this instance.
    // A stale scheduling flag must not start another compaction that could
    // delete files needed by either possible MANIFEST version.
    if (!bg_error_.ok()) {
      bg_work_scheduled_ = false;
      cv_.notify_all();
      if (shutting_down_) break;
      continue;
    }
    while (!shutting_down_ && bg_paused_for_test_) {
      cv_.wait(lock);
    }
    if (shutting_down_ && !bg_work_scheduled_ &&
        (imm_ == nullptr || !bg_error_.ok())) {
      break;
    }
    bg_work_scheduled_ = false;

    Status s = Status::OK();
    // 优先把 immutable MemTable 落成 SST，再处理 SST 数量触发的 compaction。
    if (imm_ != nullptr) {
      s = FlushImmTable(lock);
    }
    if (s.ok()) {
      while (bg_error_.ok() && NeedCompactionLocked()) {
        s = CompactSizeTiered(lock);
        if (!s.ok()) {
          break;
        }
      }
    }
    if (!s.ok() && bg_error_.ok()) {
      // 记录首个后台失败；写入方之后不能继续接收可能无法安全 flush 的数据。
      bg_error_ = s;
    }
    // 若仍有工作（例如 flush 后又满足 compaction），继续调度。
    MaybeScheduleBackgroundWork();
    cv_.notify_all();
  }
}

Status DBImpl::FlushImmTable(std::unique_lock<std::mutex>& lock) {
  if (imm_ == nullptr) {
    return Status::OK();
  }

  MemTable* imm = imm_;
  const uint64_t sst_number = next_file_number_++;
  const std::string fname = TableFileName(dbname_, sst_number);
  const auto hook = bg_hook_for_test_;

  // 传入后台线程持有的 unique_lock，才能在构建文件时解锁、提交 tables_/MANIFEST 前再上锁。
  // imm_ 已不可变，可在不持 DB 锁时遍历并做较慢的 SST 文件 I/O。
  // 前台仍可读它、写新的 mem_；但不能替换 imm_，所以 mem_ 再满时写入方会等待。
  lock.unlock();

  Status s = Status::OK();
  bool has_entries = false;
  {
    TableBuilder builder(env_, fname);
    // MemTable 迭代器按 internal key 排序；SST 保留版本号和删除类型供后续读/合并使用。
    std::unique_ptr<MemTable::Iterator> it(imm->NewIterator());
    it->SeekToFirst();
    while (it->Valid()) {
      has_entries = true;
      builder.Add(it->key(), it->value());
      it->Next();
    }
    if (has_entries) {
      s = builder.Finish();
    } else {
      s = builder.Abandon();
    }
  }

  std::unique_ptr<Table> table;
  if (s.ok() && has_entries) {
    s = Table::Open(env_, fname, &table);
    if (s.ok()) {
      table->set_number(sst_number);
    }
  }
  if (s.ok() && hook) hook("flush_sst_synced");
  // The SST name must be durable before a new MANIFEST can reference it.
  // A failure here leaves the previous MANIFEST and WAL as recovery sources.
  if (s.ok() && has_entries) s = env_->SyncDir(dbname_);

  lock.lock();
  if (!s.ok()) {
    // 未完成的 SST 不得进入文件集合；保留 imm_ 和旧 WAL，恢复仍有原始数据来源。
    if (has_entries) {
      env_->DeleteFile(fname).ok();
    }
    return s;
  }

  if (has_entries) {
    std::vector<uint64_t> new_tables;
    new_tables.reserve(tables_.size() + 1);
    for (const auto& existing : tables_) {
      new_tables.push_back(existing->number());
    }
    new_tables.push_back(sst_number);
    // SST 已完整同步；先让 MANIFEST 引用它并清除 prev WAL，再删旧 WAL。
    // 若 MANIFEST 写失败，保留 imm_ / prev WAL，让 DB 报错而不是丢掉唯一恢复副本。
    ManifestSaveOutcome outcome = ManifestSaveOutcome::kNotInstalled;
    s = PersistManifestWithTables(new_tables, /*prev_log_number=*/0, &outcome);
    if (!s.ok()) {
      // A renamed MANIFEST may already reference this SST even when SyncDir
      // failed. Keep both the new SST and old WAL until recovery decides.
      if (outcome == ManifestSaveOutcome::kNotInstalled) {
        env_->DeleteFile(fname).ok();
      }
      return s;
    }
    if (bg_hook_for_test_) bg_hook_for_test_("flush_manifest_installed");
    tables_.push_back(std::move(table));
    const uint64_t obsolete_log = prev_log_number_;
    prev_log_number_ = 0;
    if (obsolete_log != 0) {
      const std::string old_path = LogFileName(dbname_, obsolete_log);
      if (env_->FileExists(old_path)) {
        env_->DeleteFile(old_path).ok();
        env_->SyncDir(dbname_).ok();//删文件后需要 sync 目录。
      }
    }
  }

  imm_->Unref();
  imm_ = nullptr;
  return Status::OK();
}

Status DBImpl::CompactSizeTiered(std::unique_lock<std::mutex>& lock) {
  std::vector<size_t> input_idxs;
  if (!PickSizeTieredCompaction(tables_, options_.compaction_trigger,
                                &input_idxs)) {
    return Status::OK();
  }

  std::vector<Table*> inputs;
  std::vector<uint64_t> input_numbers;
  inputs.reserve(input_idxs.size());
  for (size_t idx : input_idxs) {
    inputs.push_back(tables_[idx].get());
    input_numbers.push_back(tables_[idx]->number());
  }

  const uint64_t out_number = next_file_number_++;
  const std::string out_fname = TableFileName(dbname_, out_number);
  const auto hook = bg_hook_for_test_;

  // 和 flush 一样，文件合并期间释放锁；后台线程独占 tables_ 的变更，输入对象不会被并发释放。
  lock.unlock();
  Status s = CompactTables(env_, out_fname, inputs);
  std::unique_ptr<Table> out_table;
  if (s.ok()) {
    s = Table::Open(env_, out_fname, &out_table);
    if (s.ok()) {
      out_table->set_number(out_number);
    }
  }
  if (s.ok() && hook) hook("compaction_sst_synced");
  // Persist the new SST directory entry before publishing its name in the
  // MANIFEST. On failure, only this unreferenced output is discarded.
  if (s.ok()) s = env_->SyncDir(dbname_);
  lock.lock();

  if (!s.ok()) {
    // 合并失败时不改 MANIFEST 或输入表，只丢弃未提交的输出文件。
    env_->DeleteFile(out_fname).ok();
    return s;
  }

  std::set<uint64_t> drop(input_numbers.begin(), input_numbers.end());
  std::vector<uint64_t> new_table_numbers;
  for (const auto& t : tables_) {
    if (drop.count(t->number()) == 0) {
      new_table_numbers.push_back(t->number());
    }
  }
  new_table_numbers.push_back(out_number);
  // 新 SST 完整后先更新 MANIFEST；崩溃恢复从此采用新表集合，旧表随后才可删除。
  ManifestSaveOutcome outcome = ManifestSaveOutcome::kNotInstalled;
  s = PersistManifestWithTables(new_table_numbers, prev_log_number_, &outcome);
  if (!s.ok()) {
    if (outcome == ManifestSaveOutcome::kNotInstalled) {
      env_->DeleteFile(out_fname).ok();
    }
    return s;
  }
  if (bg_hook_for_test_) bg_hook_for_test_("compaction_manifest_installed");

  std::vector<std::unique_ptr<Table>> kept;
  kept.reserve(tables_.size() - input_numbers.size() + 1);
  for (auto& t : tables_) {
    if (drop.count(t->number()) == 0) {
      kept.push_back(std::move(t));
    } else {
      // 新版本集合已安装，旧 SST 才可以从内存和磁盘移除。
      const std::string old = TableFileName(dbname_, t->number());
      t.reset();
      env_->DeleteFile(old).ok();
    }
  }
  kept.push_back(std::move(out_table));
  tables_.swap(kept);

  env_->SyncDir(dbname_).ok();
  ++compaction_count_;
  return Status::OK();
}

// 为即将执行的 Write 留出可写 mem_。
// 必须接收调用方的 unique_lock 引用：cv_.wait(lock) 会临时释放 Write 持有的 mutex，
// 让后台线程完成 FlushImmTable；唤醒时重新持锁，并由循环重新检查条件。
Status DBImpl::MakeRoomForWrite(std::unique_lock<std::mutex>& lock) {
  while (true) {
    if (!bg_error_.ok()) {
      return bg_error_;
    }
    if (mem_->ApproximateMemoryUsage() < options_.write_buffer_size) {
      return Status::OK();
    }
    if (imm_ != nullptr) {
      // 唯一的 imm_ 槽位仍被上一轮 flush 占用；compaction 不会清理这个槽位。
      MaybeScheduleBackgroundWork();
      cv_.wait(lock);
      // 醒来后 mem_ 用量和 imm_ 状态都可能已变，回到循环顶部重做判断。
      continue;
    }
    // 当前表已满且 imm_ 空闲：先切日志并写入恢复元数据，再冻结旧 mem_、创建新 mem_。
    const uint64_t new_log = next_file_number_++;
    Status s = RotateMemTableLog(new_log);
    if (!s.ok()) {
      return s;
    }
    imm_ = mem_;
    mem_ = new MemTable();
    mem_->Ref();
    MaybeScheduleBackgroundWork();
    return Status::OK();
  }
}

Status DBImpl::Write(const WriteOptions& options, WriteBatch* updates) {
  PendingWriter writer;
  writer.updates = updates;
  writer.sync = options.sync.value_or(options_.sync);
  writer.wal_bytes = updates->Contents().size() + 8;
  if (updates->Contents().size() > 64 * 1024 * 1024) {
    return Status::InvalidArgument("WAL record exceeds 64 MiB");
  }

  // Allocate the largest possible group before publishing a pointer to this
  // stack-owned Writer. An allocation failure after registration would leave
  // Close waiting for a Writer that has already unwound.
  const size_t max_writers = options_.enable_group_commit
      ? options_.group_commit_max_writers : 1;
  std::vector<PendingWriter*> group;
  try {
    group.reserve(max_writers);
  } catch (const std::exception&) {
    return Status::IOError("not executed: group allocation failed");
  }

  std::unique_lock<std::mutex> queue_lock(writers_mutex_);
  if (closing_) return Status::IOError("not executed: db is closing");
  if (!coordinator_error_.ok()) {
    return Status::IOError("not executed: " + coordinator_error_.ToString());
  }
  if (updates->Count() == 0) return Status::OK();
  try {
    waiting_writers_.push_back(&writer);
  } catch (const std::bad_alloc&) {
    return Status::IOError("not executed: writer queue allocation failed");
  }
  ++active_writers_;
  writers_cv_.notify_all();

  while (!writer.done) {
    if (!leader_active_ && !waiting_writers_.empty() &&
        waiting_writers_.front() == &writer) {
      leader_active_ = true;
      const auto deadline = std::chrono::steady_clock::now() +
          std::chrono::microseconds(options_.enable_group_commit
                                        ? options_.group_commit_wait_us : 0);
      bool deadline_seal = false;
      while (options_.enable_group_commit && !writer.done) {
        size_t bytes = 0;
        size_t members = 0;
        for (PendingWriter* pending : waiting_writers_) {
          if (members == options_.group_commit_max_writers) break;
          if (members != 0 &&
              (bytes >= options_.group_commit_max_bytes ||
               pending->wal_bytes > options_.group_commit_max_bytes - bytes))
            break;
          bytes += pending->wal_bytes;
          ++members;
        }
        if (members == options_.group_commit_max_writers ||
            members < waiting_writers_.size() ||
            bytes >= options_.group_commit_max_bytes)
          break;
        if (std::chrono::steady_clock::now() >= deadline) {
          deadline_seal = true;
          break;
        }
        writers_cv_.wait_until(queue_lock, deadline);
      }
      if (writer.done) continue;  // Close canceled the collecting group.

      group.clear();
      size_t bytes = 0;
      bool sync_required = false;
      while (!waiting_writers_.empty() && group.size() < max_writers) {
        PendingWriter* next = waiting_writers_.front();
        if (!group.empty() &&
            (bytes >= options_.group_commit_max_bytes ||
             next->wal_bytes > options_.group_commit_max_bytes - bytes))
          break;
        group.push_back(next);
        bytes += next->wal_bytes;
        sync_required |= next->sync;
        waiting_writers_.pop_front();
      }
      ++group_stats_.groups;
      group_stats_.writers += group.size();
      group_stats_.max_writers =
          std::max<uint64_t>(group_stats_.max_writers, group.size());
      if (deadline_seal) ++group_stats_.deadline_seals;
      group_executing_ = true;
      queue_lock.unlock();
      bool storage_error = false;
      Status result;
      try {
        result = ExecuteGroup(group, sync_required, &storage_error);
      } catch (const std::exception&) {
        // Once a group has been sealed, storage may already have changed.
        // Fail stop and complete every Writer instead of leaking live stack
        // pointers in the sealed group.
        std::lock_guard<std::mutex> storage_lock(mutex_);
        if (bg_error_.ok()) {
          bg_error_ = Status::IOError("unexpected group execution exception");
        }
        result = Status::IOError("outcome unknown: group execution exception");
        storage_error = true;
      }
      queue_lock.lock();
      if (storage_error && coordinator_error_.ok()) {
        coordinator_error_ = result;
        while (!waiting_writers_.empty()) {
          PendingWriter* pending = waiting_writers_.front();
          waiting_writers_.pop_front();
          pending->result =
              Status::IOError("not executed: " + result.ToString());
          pending->done = true;
        }
      }
      for (PendingWriter* member : group) {
        member->result = result;
        member->done = true;
      }
      group_executing_ = false;
      leader_active_ = false;
      writers_cv_.notify_all();
    } else {
      writers_cv_.wait(queue_lock);
    }
  }
  Status result = writer.result;
  --active_writers_;
  writers_cv_.notify_all();
  return result;
}

Status DBImpl::ExecuteGroup(const std::vector<PendingWriter*>& group,
                            bool sync_required, bool* storage_error) {
  *storage_error = false;
  std::unique_lock<std::mutex> lock(mutex_);
  if (closed_) return Status::IOError("not executed: db is closed");
  if (!bg_error_.ok()) {
    *storage_error = true;
    return Status::IOError("not executed: " + bg_error_.ToString());
  }
  SequenceNumber end = last_sequence_;
  Status s;
  for (PendingWriter* writer : group) {
    const SequenceNumber count = writer->updates->Count();
    if (end >= kMaxSequenceNumber || count > kMaxSequenceNumber - end) {
      return Status::InvalidArgument("sequence range exhausted");
    }
    writer->updates->SetSequence(end + 1);
    s = writer->updates->Validate();
    if (!s.ok()) return s;
    end += count;
  }

  // Pure validation must precede WAL rotation and MANIFEST updates.
  s = MakeRoomForWrite(lock);
  if (!s.ok()) {
    if (bg_error_.ok()) bg_error_ = s;
    *storage_error = true;
    return Status::IOError("not executed: " + s.ToString());
  }

  // Each Writer keeps a separate physical WAL record. Any failure after the
  // first append may still leave a replayable prefix, so the whole group
  // receives an unknown outcome and this DB instance becomes fail-stop.
  for (PendingWriter* writer : group) {
    s = log_->AddRecord(writer->updates->Contents());
    if (!s.ok()) {
      if (bg_error_.ok()) bg_error_ = s;
      *storage_error = true;
      return Status::IOError("outcome unknown: " + s.ToString());
    }
  }
  if (sync_required) {
    s = log_->Sync();
    if (!s.ok()) {
      if (bg_error_.ok()) bg_error_ = s;
      *storage_error = true;
      return Status::IOError("outcome unknown: " + s.ToString());
    }
  }
  try {
    size_t applied = 0;
    for (PendingWriter* writer : group) {
      if (applied == apply_failure_after_for_test_) {
        apply_failure_after_for_test_ = static_cast<size_t>(-1);
        s = Status::IOError("injected MemTable apply failure");
        if (bg_error_.ok()) bg_error_ = s;
        *storage_error = true;
        return Status::IOError("outcome unknown: " + s.ToString());
      }
      s = writer->updates->InsertInto(mem_);
      if (!s.ok()) {
        if (bg_error_.ok()) bg_error_ = s;
        *storage_error = true;
        return Status::IOError("outcome unknown: " + s.ToString());
      }
      ++applied;
    }
  } catch (const std::bad_alloc&) {
    s = Status::IOError("MemTable allocation failed during group apply");
    if (bg_error_.ok()) bg_error_ = s;
    *storage_error = true;
    return Status::IOError("outcome unknown: " + s.ToString());
  }
  // Get and the background worker share mutex_. Neither can observe a
  // partially applied group; the published sequence advances exactly once.
  last_sequence_ = end;
  return Status::OK();
}

Status DBImpl::Put(const WriteOptions& options, const Slice& key,
                   const Slice& value) {
  if (key.empty()) {
    return Status::InvalidArgument("empty key is not allowed");
  }
  // 单条 Put 也编码成 WriteBatch，以复用统一的 WAL 和 MemTable 写路径。
  WriteBatch batch;
  batch.Put(key, value);
  return Write(options, &batch);
}

Status DBImpl::Delete(const WriteOptions& options, const Slice& key) {
  if (key.empty()) {
    return Status::InvalidArgument("empty key is not allowed");
  }
  // Delete 写入带序列号的删除标记；不在这里直接改写或扫描 SST 文件。
  WriteBatch batch;
  batch.Delete(key);
  return Write(options, &batch);
}

Status DBImpl::GetFromTables(const Slice& user_key, std::string* value) {
  // tables_ 的新旧顺序不等于同一 key 的版本顺序；必须比较命中记录的 sequence。
  bool any_found = false;
  SequenceNumber best_sequence = 0;
  Status best_status = Status::NotFound(user_key.ToString());
  std::string best_value;
  for (const auto& table : tables_) {
    bool found = false;
    SequenceNumber sequence = 0;
    std::string candidate;
    Status s = table->Get(user_key, last_sequence_, &candidate, &found,
                          &sequence);
    if (!s.ok() && !s.IsNotFound()) {
      // 只有 NotFound 表示正常的“本表无值/已删除”；损坏或 I/O 错误应直接上报。
      return s;
    }
    // found=true + NotFound 代表本表命中 tombstone；它也要参与比较并可能压过旧 value。
    if (found && (!any_found || sequence > best_sequence)) {
      any_found = true;
      best_sequence = sequence;
      best_status = s;
      best_value = std::move(candidate);
    }
  }
  if (!any_found) return Status::NotFound(user_key.ToString());
  if (best_status.ok()) *value = std::move(best_value);
  return best_status.IsNotFound() ? Status::NotFound(user_key.ToString())
                                  : best_status;
}

Status DBImpl::Get(const ReadOptions& /*options*/, const Slice& key,
                   std::string* value) {
  if (closing_fast_.load(std::memory_order_acquire))
    return Status::IOError("db is closing");
  // GetFromTables 可能随机读 SST；当前锁覆盖整个读路径，所以磁盘读期间写请求也会等待。
  std::lock_guard<std::mutex> lock(mutex_);
  if (closing_fast_.load(std::memory_order_acquire))
    return Status::IOError("db is closing");
  if (closed_) {
    return Status::IOError("db is closed");
  }
  // A failed WAL/Apply operation may have left uncommitted MemTable entries.
  // Refuse reads in this instance until a fresh Open rebuilds valid state.
  if (!bg_error_.ok()) return bg_error_;

  // 本次读取以当前 last_sequence_ 为上界；并发写入不能让结果混入更晚版本。
  LookupKey lkey(key, last_sequence_);
  Status s = mem_->Get(lkey, value);
  if (s.ok()) {
    return s;
  }
  if (s.IsNotFound() && s.message() == "deleted") {
    // 这是命中的删除标记，不是“当前表没找到”；不能再去旧层找值。
    return Status::NotFound(key.ToString());
  }

  if (imm_ != nullptr) {
    s = imm_->Get(lkey, value);
    if (s.ok()) {
      return s;
    }
    if (s.IsNotFound() && s.message() == "deleted") {
      // imm_ 比所有 SST 新；其中的 tombstone 同样必须阻止 SST 中旧值复活。
      return Status::NotFound(key.ToString());
    }
  }

  return GetFromTables(key, value);
}

void DBImpl::WaitForBackgroundForTest() {
  std::unique_lock<std::mutex> lock(mutex_);
  for (;;) {
    if (!bg_error_.ok()) break;
    MaybeScheduleBackgroundWork();
    if (imm_ == nullptr && !bg_work_scheduled_ && !NeedCompactionLocked()) {
      break;
    }
    cv_.wait_for(lock, std::chrono::milliseconds(50));
  }
}

void DBImpl::SetBackgroundPausedForTest(bool paused) {
  std::lock_guard<std::mutex> lock(mutex_);
  bg_paused_for_test_ = paused;
  if (!paused) cv_.notify_all();
}

void DBImpl::SetBackgroundHookForTest(
    std::function<void(const char*)> hook) {
  std::lock_guard<std::mutex> lock(mutex_);
  bg_hook_for_test_ = std::move(hook);
}

size_t DBImpl::SstCountForTest() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return tables_.size();
}

uint64_t DBImpl::CompactionCountForTest() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return compaction_count_;
}

size_t DBImpl::WaitingWritersForTest() const {
  std::lock_guard<std::mutex> lock(writers_mutex_);
  return waiting_writers_.size();
}

DBImpl::GroupStats DBImpl::GroupStatsForTest() const {
  std::lock_guard<std::mutex> lock(writers_mutex_);
  return group_stats_;
}

void DBImpl::SetApplyFailureForTest(size_t after_writers) {
  std::lock_guard<std::mutex> lock(mutex_);
  apply_failure_after_for_test_ = after_writers;
}

Status DBImpl::Close() {
  // Serialize multiple Close callers. Closing is published to the write
  // coordinator before storage teardown, so no new Writer can enter while
  // this call drains a sealed group and cancels unsealed requests.
  std::lock_guard<std::mutex> close_call(close_call_mutex_);
  {
    std::unique_lock<std::mutex> queue_lock(writers_mutex_);
    closing_ = true;
    closing_fast_.store(true, std::memory_order_release);
    while (!waiting_writers_.empty()) {
      PendingWriter* pending = waiting_writers_.front();
      waiting_writers_.pop_front();
      pending->result = Status::IOError("not executed: db is closing");
      pending->done = true;
    }
    if (!group_executing_) leader_active_ = false;
    writers_cv_.notify_all();
  }
  // A sealed Writer may be waiting for a paused immutable Flush. Release the
  // coordinator lock before touching storage, then allow that Flush to finish
  // before waiting for active Writers to drain.
  {
    std::lock_guard<std::mutex> lock(mutex_);
    bg_paused_for_test_ = false;
    cv_.notify_all();
  }
  {
    std::unique_lock<std::mutex> queue_lock(writers_mutex_);
    writers_cv_.wait(queue_lock, [this] { return active_writers_ == 0; });
  }
  {
    std::unique_lock<std::mutex> lock(mutex_);
    if (closed_) {
      return close_result_;
    }
    // 等待已排队的 immutable flush / compaction；当前 mem_ 由活动 WAL 保护，
    // 正常关闭不必把它强制转换成 SST。先离开此作用域再 join，避免后台线程等同一把锁。
    MaybeScheduleBackgroundWork();
    while (bg_error_.ok() &&
           (imm_ != nullptr || bg_work_scheduled_ || NeedCompactionLocked())) {
      MaybeScheduleBackgroundWork();
      cv_.wait_for(lock, std::chrono::milliseconds(50));
    }

    shutting_down_ = true;
    cv_.notify_all();
  }

  if (bg_thread_.joinable()) {
    bg_thread_.join();
  }

  std::lock_guard<std::mutex> lock(mutex_);
  Status s = Status::OK();
  if (log_) {
    Status sync = log_->Sync();
    Status close = log_->Close();
    if (!sync.ok()) {
      s = sync;
    } else if (!close.ok()) {
      s = close;
    }
    log_.reset();
  }
  if (mem_) {
    mem_->Unref();
    mem_ = nullptr;
  }
  if (imm_) {
    imm_->Unref();
    imm_ = nullptr;
  }
  tables_.clear();
  closed_ = true;
  close_result_ = bg_error_.ok() ? s : bg_error_;
  return close_result_;
}

Status DB::Open(const Options& options, const std::string& name, DB** dbptr) {
  *dbptr = nullptr;
  DBImpl* impl = new DBImpl(options, name);
  Status s = impl->Open();
  if (!s.ok()) {
    delete impl;
    return s;
  }
  *dbptr = impl;
  return Status::OK();
}

}  // namespace minikv
