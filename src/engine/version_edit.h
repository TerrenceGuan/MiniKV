#pragma once

#include <memory>
#include <string>
#include <vector>

#include "engine/dbformat.h"
#include "engine/table.h"
#include "env.h"
#include "minikv/status.h"

namespace minikv {

// 磁盘版本元数据。prev_log_number 在 MemTable 刷盘完成前保留其 WAL。
struct VersionEdit {
  uint64_t next_file_number = 0;
  SequenceNumber last_sequence = 0;
  uint64_t log_number = 0;
  uint64_t prev_log_number = 0;
  std::vector<uint64_t> sst_numbers;
};

// 重命名或后续目录同步失败时，持久化的 MANIFEST
// 版本可能未知；调用方须保留新旧文件来源。
enum class ManifestSaveOutcome {
  kNotInstalled,
  kInstalled,
  kIndeterminate,
};

Status SaveManifest(Env* env, const std::string& dbname,
                    const VersionEdit& edit, ManifestSaveOutcome* outcome);
Status SaveManifest(Env* env, const std::string& dbname,
                    const VersionEdit& edit);
Status LoadManifest(Env* env, const std::string& dbname, VersionEdit* edit,
                    bool* found);

}  // 命名空间 minikv
