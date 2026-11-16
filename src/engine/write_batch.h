#pragma once

#include <string>

#include "engine/dbformat.h"
#include "minikv/slice.h"
#include "minikv/status.h"

namespace minikv {

class MemTable;

// 一批写操作的编码，作为一条 WAL 记录落盘。
class WriteBatch {
 public:
  // 遍历回调：Put / Delete。
  class Handler {
   public:
    virtual ~Handler() = default;
    virtual void Put(const Slice& key, const Slice& value) = 0;
    virtual void Delete(const Slice& key) = 0;
  };

  WriteBatch();

  void Clear();
  void Put(const Slice& key, const Slice& value);
  void Delete(const Slice& key);

  void SetSequence(SequenceNumber seq);
  SequenceNumber Sequence() const;

  size_t Count() const;
  Slice Contents() const {
    return Slice(rep_);
  }
  void SetContents(const Slice& contents);

  // 按编码顺序回调每条操作。
  // 编码和序号范围会先完整校验；失败时不会调用 Handler。
  Status Iterate(Handler* handler) const;

  // 校验整条 WAL payload，不产生 MemTable 或 Handler 副作用。
  Status Validate() const;

  // 将 batch 应用到 MemTable。
  Status InsertInto(MemTable* mem) const;

  static const size_t kHeader = 12;  // 序号占 8 字节，数量占 4 字节

 private:
  // 记录编码：seq(8) + count(4) + [type(1) + key_len(4) + key + value_len(4) +
  // value]，共 N 项
  std::string rep_;
};

}  // 命名空间 minikv
