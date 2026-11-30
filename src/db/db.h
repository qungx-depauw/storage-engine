#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/status.h"
#include "memtable/memtable.h"
#include "storage/buffer_pool.h"
#include "storage/object_store.h"
#include "wal/wal.h"

namespace engine {

struct DBOptions {
  std::string data_dir = "./data";
  size_t memtable_flush_threshold_bytes = MemTable::kDefaultFlushThresholdBytes;

  // Checkpoint 2: background compaction. `object_store` is optional and not
  // owned by DB -- pass a RetryingObjectStore wrapping a MinioObjectStore
  // (or LocalFsObjectStore, for offline demos/tests) to have every flushed
  // SSTable uploaded after it's written locally. Leave it null to flush to
  // local disk only, which is what every Checkpoint-1-era test still does.
  ObjectStoreClient* object_store = nullptr;
  std::string object_store_bucket = "engine-sstables";
  // Checkpoint 4: prepended to every object key this DB writes/reads in the
  // shared bucket (e.g. "n1-" -> "n1-1.sst"), so multiple cluster nodes can
  // share one bucket without overwriting each other's SSTables. Empty for a
  // standalone node, which keeps Checkpoint 2/3 object names unchanged.
  std::string object_key_prefix;
  bool enable_background_compaction = true;
  std::chrono::milliseconds compaction_poll_interval{50};

  // Checkpoint 3: how many SSTable-file-sized blocks the Buffer Pool Manager
  // can hold in RAM at once before it starts CLOCK-evicting. Deliberately
  // small by default (demo-friendly: a handful of PUT/FLUSH/GET cycles is
  // enough to force a real eviction on camera), not sized for a production
  // working set.
  size_t buffer_pool_capacity = 8;
};

// The local single-node storage engine. Checkpoint 1 covered the durable
// write path: every mutation goes to the WAL (fsync'd on local NVMe) before
// the lock-free skip-list MemTable, and Open() replays the WAL to rebuild
// the MemTable after a restart/crash.
//
// Checkpoint 2 adds the background compaction thread this header used to
// just describe as a TODO: once MemTable::ShouldFlush() trips, the thread
// swaps in a fresh MemTable, serializes the full one to an immutable
// SSTable on local disk (storage/sstable.h), and -- if `object_store` is
// configured -- uploads it (storage/object_store.h / minio_object_store.h).
// A tiny manifest file under <data_dir>/sst/MANIFEST records which SSTables
// exist, in flush order, for Checkpoint 3's read path to consume.
//
// Checkpoint 3 wires that read path up: a MemTable miss in Get() now walks
// the manifest's SSTables newest-first through a BufferPool (CLOCK
// eviction, storage/buffer_pool.h) keyed by SSTable filename. A cache hit
// serves the table's bytes straight from RAM; a cache miss fetches them --
// from the cloud object store if one is configured (the "pull from MinIO
// on a cache miss" demo bullet), falling back to the local .sst file
// otherwise -- and populates the cache, possibly CLOCK-evicting another
// table to make room. Every branch is logged (see db.cc) so the demo can
// show real cache HIT/MISS/EVICT lines, not just assert them in a test.
class DB {
 public:
  DB() = default;
  ~DB();

  DB(const DB&) = delete;
  DB& operator=(const DB&) = delete;

  Status Open(const DBOptions& options);
  Status Close();

  // Durable write path: WAL::Append (fsync) then MemTable::Put. Returns
  // non-OK if the WAL write fails, in which case the MemTable is left
  // untouched so reads never observe an un-durable write.
  Status Put(const std::string& key, const std::string& value);
  Status Delete(const std::string& key);

  // Read path: MemTable first (newest data). On a MemTable miss, falls
  // through to the Buffer Pool Manager + SSTables/object store (Checkpoint
  // 3) -- see ReadFromSSTables below -- so a key that's already been
  // flushed out of the MemTable is still found.
  Status Get(const std::string& key, std::string* out_value);

  size_t ApproxMemTableBytes() const;
  size_t ApproxMemTableKeys() const;

  // Checkpoint 3 Buffer Pool observability, for STATUS output / tests.
  size_t BufferPoolSize() const;
  size_t BufferPoolCapacity() const { return options_.buffer_pool_capacity; }
  uint64_t CacheHits() const { return cache_hits_.load(std::memory_order_relaxed); }
  uint64_t CacheMisses() const { return cache_misses_.load(std::memory_order_relaxed); }

  // Blocks until the current MemTable (whatever its size) has been flushed
  // to an SSTable and, if configured, uploaded. Lets the CLI/demo trigger a
  // flush on command instead of waiting to accumulate 4 MiB of writes.
  Status ForceFlush();

  // Number of SSTables flushed so far this Open() session (read from the
  // in-memory manifest the compaction thread maintains).
  size_t SSTableCount() const;
  std::vector<std::string> FlushedSSTablePaths() const;

 private:
  uint64_t NextSeq() { return next_seq_.fetch_add(1, std::memory_order_relaxed); }

  // Checkpoint 3 read path: called by Get() only after a MemTable miss.
  // Walks the flushed-SSTable manifest newest-to-oldest, consulting (and
  // populating) buffer_pool_ for each table's raw bytes before parsing and
  // point-looking-up `key` in it. Returns the first match found (live value
  // or tombstone-as-NotFound), or NotFound if `key` isn't in any table.
  Status ReadFromSSTables(const std::string& key, std::string* out_value);

  // Produces the raw bytes of SSTable `filename`, going through
  // buffer_pool_ first. Logs cache HIT/MISS, which backing store served the
  // MISS (cloud object store vs. local disk), and any CLOCK eviction.
  Status LoadSSTableBytes(const std::string& filename, std::string* out_bytes);

  void CompactionLoop();
  // Swaps out the current MemTable (if it should flush, or `force` is set)
  // and serializes+uploads it. Returns true if a flush actually happened.
  bool MaybeFlushOnce(bool force);
  Status LoadManifest();
  Status AppendManifest(const std::string& sst_filename);

  DBOptions options_;
  std::unique_ptr<WriteAheadLog> wal_;

  // Guards swapping the memtable_ pointer itself (the compaction thread
  // swaps it out under a unique_lock; Put/Delete/Get take a shared_lock just
  // long enough to read the pointer and call into it -- the skip list
  // underneath stays lock-free, this only serializes against the rare
  // pointer swap, not against other readers/writers).
  mutable std::shared_mutex memtable_mu_;
  std::unique_ptr<MemTable> memtable_;
  // The MemTable currently being flushed to an SSTable. It stays readable
  // until that SSTable is registered in the manifest, so a Get() can never
  // fall into the gap between "swapped out of memtable_" and "visible as an
  // SSTable" (found by the Checkpoint 4 concurrency benchmark: preloaded keys
  // briefly read as NotFound while a flush was in flight). Guarded by memtable_mu_.
  std::shared_ptr<MemTable> immutable_;
  // Serializes flushes (compaction thread vs. ForceFlush) so there is at most
  // one immutable MemTable at a time.
  std::mutex flush_mu_;

  std::atomic<uint64_t> next_seq_{1};
  std::mutex wal_write_mu_;  // serializes WAL appends; MemTable writes stay lock-free

  // Background compaction thread state.
  std::thread compaction_thread_;
  std::mutex compaction_cv_mu_;
  std::condition_variable compaction_cv_;
  std::atomic<bool> stop_compaction_{false};

  // Manifest of flushed SSTables (append-only, in flush order). Protected by
  // its own mutex since both the compaction thread (writer) and
  // STATUS/ForceFlush callers (readers) touch it.
  mutable std::mutex manifest_mu_;
  std::vector<std::string> sstable_filenames_;
  std::atomic<uint64_t> next_sstable_id_{1};

  // Checkpoint 3: Buffer Pool Manager caching whole-SSTable bytes, keyed by
  // filename, plus hit/miss counters for STATUS/demo output.
  std::unique_ptr<BufferPool> buffer_pool_;
  std::atomic<uint64_t> cache_hits_{0};
  std::atomic<uint64_t> cache_misses_{0};

  bool open_ = false;
};

}  // namespace engine
