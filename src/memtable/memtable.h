#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>

#include "memtable/skiplist.h"

namespace engine {

struct MemValue {
  std::string data;
  bool tombstone = false;
};

// MemTable: the in-memory write buffer backing the LSM-tree, implemented as
// a lock-free skip list so concurrent client writes never block each other
// on a mutex (see skiplist.h for the concurrency argument). Once
// ApproxBytes() crosses a threshold, the DB swaps this table out for a
// fresh one and hands the full one to a background compaction thread to
// serialize into an immutable SSTable (Checkpoint 2).
class MemTable {
 public:
  // 4 MiB default flush threshold, matching common LSM engine defaults
  // (e.g. RocksDB's write_buffer_size ballpark) so Checkpoint 1's local
  // PUT/GET/DELETE path already exercises the size accounting Checkpoint 2
  // will trigger compaction on.
  static constexpr size_t kDefaultFlushThresholdBytes = 4 * 1024 * 1024;

  explicit MemTable(size_t flush_threshold_bytes = kDefaultFlushThresholdBytes)
      : flush_threshold_bytes_(flush_threshold_bytes) {}

  // Inserts/overwrites `key` with `value` at sequence number `seq`. Callers
  // (DB) are responsible for assigning a monotonically increasing `seq`
  // (typically via a std::atomic<uint64_t> counter) *before* calling this,
  // matching the order the WAL record for the same mutation was appended.
  void Put(const std::string& key, const std::string& value, uint64_t seq);

  // Inserts a tombstone for `key` at sequence number `seq`.
  void Delete(const std::string& key, uint64_t seq);

  // Returns true and fills `out_value`/`out_tombstone` if key is present
  // (including as a tombstone, which callers should treat as "not found").
  bool Get(const std::string& key, std::string* out_value, bool* out_tombstone) const;

  size_t ApproxKeyCount() const { return list_.ApproxSize(); }
  size_t ApproxBytes() const { return approx_bytes_.load(std::memory_order_relaxed); }
  bool ShouldFlush() const { return ApproxBytes() >= flush_threshold_bytes_; }

  // Ordered iteration for compaction (see skiplist.h ForEach).
  template <typename Fn>
  void ForEach(Fn&& fn) const {
    list_.ForEach([&](const std::string& key, const MemValue& v, uint64_t seq) {
      fn(key, v, seq);
    });
  }

 private:
  LockFreeSkipList<MemValue> list_;
  std::atomic<size_t> approx_bytes_{0};
  size_t flush_threshold_bytes_;
};

}  // namespace engine
