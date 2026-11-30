#pragma once

#include <cstddef>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace engine {

// Intelligent local Buffer Pool Manager (Checkpoint 3): caches
// cloud-fetched SSTable blocks in RAM so repeated reads of hot keys don't
// pay a MinIO/S3 round trip every time. Implemented now as a real, testable
// CLOCK (second-chance) eviction cache over opaque byte-string blocks --
// the same policy family the proposal names (LRU-K or Clock) -- so
// Checkpoint 3 only needs to wire cache misses to the object-store read
// path (TODO below) rather than build the cache itself.
class BufferPool {
 public:
  explicit BufferPool(size_t capacity_entries);

  // Returns true and fills `out` if `block_key` is cached. Marks the entry
  // as recently referenced (Clock's "second chance" bit).
  bool Get(const std::string& block_key, std::string* out);

  // Inserts or updates a cached block, evicting via Clock if at capacity.
  // Returns the block_key of whatever frame got evicted to make room for
  // this insert, or "" if nothing was evicted (room was available, or this
  // call just updated an existing key in place). DB::Get (db.cc) logs this
  // so the Checkpoint 3 demo can show the CLOCK policy actually removing a
  // stale block from RAM, not just assert it in a test.
  std::string Put(const std::string& block_key, std::string data);

  size_t Size() const;
  size_t Capacity() const { return capacity_; }

  // Wired into DB::Get's read path (db.cc) as:
  //   if (!buffer_pool.Get(block_key, &data)) {
  //     status = object_store->GetObject(bucket, block_key, &data);
  //     std::string evicted = buffer_pool.Put(block_key, data);
  //   }
  // with LOG_INFO/LOG_SUCCESS around each branch so the checkpoint-3 demo
  // shows "cache hit" vs "cache miss -> fetched from cloud object store" vs
  // "CLOCK evicted <x>" console output live.

 private:
  struct Frame {
    std::string key;
    std::string data;
    bool referenced = false;
  };

  size_t capacity_;
  mutable std::mutex mu_;
  std::vector<Frame> frames_;
  std::unordered_map<std::string, size_t> index_;  // block_key -> frame slot
  size_t clock_hand_ = 0;
  size_t size_ = 0;
};

}  // namespace engine
