// Checkpoint 3's three demo bullets, tested directly against DB::Get()'s
// Buffer-Pool-backed read path (db.cc ReadFromSSTables/LoadSSTableBytes):
//   1. Cache hits vs. misses are observable (DB::CacheHits()/CacheMisses(),
//      which mirror the HIT/MISS log lines LoadSSTableBytes emits).
//   2. A cache miss on a key that's only in the cloud (no local .sst left)
//      still resolves, by fetching through ObjectStoreClient.
//   3. The CLOCK eviction policy actually removes a stale cached SSTable
//      from RAM once the Buffer Pool is at capacity.
#include "db/db.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "storage/object_store.h"

using engine::DB;
using engine::DBOptions;
using engine::ObjectStoreClient;
using engine::Status;

namespace {

std::string TempDataDir(const std::string& name) {
  auto dir = std::filesystem::temp_directory_path() / "engine_read_path_tests" / name;
  std::filesystem::remove_all(dir);
  return dir.string();
}

// A real, in-memory-backed ObjectStoreClient standing in for MinIO/RustFS,
// so these tests don't need Docker running -- same substitution Checkpoint
// 2's compaction tests already make (test_compaction.cc, test_object_store.cc).
class FakeCloudObjectStore : public ObjectStoreClient {
 public:
  Status PutObject(const std::string& bucket, const std::string& key, const std::string& data) override {
    std::lock_guard<std::mutex> lock(mu_);
    objects_[bucket + "/" + key] = data;
    return Status::OK();
  }
  Status GetObject(const std::string& bucket, const std::string& key, std::string* out_data) override {
    std::lock_guard<std::mutex> lock(mu_);
    get_calls_.push_back(bucket + "/" + key);
    auto it = objects_.find(bucket + "/" + key);
    if (it == objects_.end()) return Status::NotFound("not in fake cloud: " + key);
    *out_data = it->second;
    return Status::OK();
  }
  Status DeleteObject(const std::string& bucket, const std::string& key) override {
    std::lock_guard<std::mutex> lock(mu_);
    objects_.erase(bucket + "/" + key);
    return Status::OK();
  }

  std::vector<std::string> get_calls() const {
    std::lock_guard<std::mutex> lock(mu_);
    return get_calls_;
  }

 private:
  mutable std::mutex mu_;
  std::unordered_map<std::string, std::string> objects_;
  std::vector<std::string> get_calls_;
};

}  // namespace

TEST(ReadPathTest, GetFindsKeyInFlushedSSTableAfterMemTableMiss) {
  DBOptions opts;
  opts.data_dir = TempDataDir("flushed_key_findable");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  ASSERT_TRUE(db.Put("order-42", "shipped").ok());
  ASSERT_TRUE(db.ForceFlush().ok());
  EXPECT_EQ(db.ApproxMemTableKeys(), 0u);  // gone from the MemTable...

  std::string value;
  ASSERT_TRUE(db.Get("order-42", &value).ok());  // ...but still readable.
  EXPECT_EQ(value, "shipped");
}

TEST(ReadPathTest, SecondReadOfSameKeyIsACacheHit) {
  DBOptions opts;
  opts.data_dir = TempDataDir("cache_hit_on_reread");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  ASSERT_TRUE(db.Put("k", "v").ok());
  ASSERT_TRUE(db.ForceFlush().ok());

  std::string value;
  ASSERT_TRUE(db.Get("k", &value).ok());
  EXPECT_EQ(db.CacheMisses(), 1u);  // first read: the SSTable wasn't cached yet
  EXPECT_EQ(db.CacheHits(), 0u);

  ASSERT_TRUE(db.Get("k", &value).ok());
  EXPECT_EQ(db.CacheHits(), 1u);  // second read of the same (only) SSTable: a hit
  EXPECT_EQ(db.CacheMisses(), 1u);  // unchanged
}

TEST(ReadPathTest, CacheMissFetchesFromCloudObjectStoreWhenLocalCopyIsGone) {
  // Simulates the fully decoupled case: the local .sst was reclaimed after
  // upload (not something this engine does automatically today, but exactly
  // the scenario the proposal's "pull from MinIO on a cache miss" bullet is
  // about), so the ONLY place the data still exists is the cloud.
  DBOptions opts;
  opts.data_dir = TempDataDir("cloud_fetch_on_miss");
  FakeCloudObjectStore cloud;
  opts.object_store = &cloud;
  opts.object_store_bucket = "ckpt3-bucket";

  DB db;
  ASSERT_TRUE(db.Open(opts).ok());
  ASSERT_TRUE(db.Put("hot-key", "cloud-only-value").ok());
  ASSERT_TRUE(db.ForceFlush().ok());

  auto paths = db.FlushedSSTablePaths();
  ASSERT_EQ(paths.size(), 1u);
  ASSERT_TRUE(std::filesystem::remove(paths[0]));  // delete the local copy

  std::string value;
  ASSERT_TRUE(db.Get("hot-key", &value).ok())
      << "expected the cache-miss path to fetch the SSTable from the cloud object store";
  EXPECT_EQ(value, "cloud-only-value");
  EXPECT_EQ(db.CacheMisses(), 1u);
  EXPECT_FALSE(cloud.get_calls().empty());  // actually went to the cloud, not a stub no-op
}

TEST(ReadPathTest, ClockEvictionRemovesStaleSSTableFromBufferPoolUnderCapacity) {
  DBOptions opts;
  opts.data_dir = TempDataDir("clock_eviction_demo");
  opts.buffer_pool_capacity = 1;  // force eviction after just one more table is read

  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  ASSERT_TRUE(db.Put("alpha", "1").ok());
  ASSERT_TRUE(db.ForceFlush().ok());
  ASSERT_TRUE(db.Put("beta", "2").ok());
  ASSERT_TRUE(db.ForceFlush().ok());
  ASSERT_EQ(db.SSTableCount(), 2u);

  std::string value;
  ASSERT_TRUE(db.Get("alpha", &value).ok());  // caches alpha's SSTable (pool now full: 1/1)
  EXPECT_EQ(db.BufferPoolSize(), 1u);

  ASSERT_TRUE(db.Get("beta", &value).ok());  // must evict alpha's table to cache beta's
  EXPECT_EQ(db.BufferPoolSize(), 1u);        // still at capacity, not grown

  // alpha's SSTable was evicted, so reading alpha again is a fresh miss
  // (the data is still correct -- eviction removes the cache, not the data).
  uint64_t misses_before = db.CacheMisses();
  ASSERT_TRUE(db.Get("alpha", &value).ok());
  EXPECT_EQ(value, "1");
  EXPECT_EQ(db.CacheMisses(), misses_before + 1);
}

TEST(ReadPathTest, DeletedKeyFlushedAsTombstoneStaysNotFoundViaReadPath) {
  DBOptions opts;
  opts.data_dir = TempDataDir("tombstone_via_read_path");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  ASSERT_TRUE(db.Put("gone", "x").ok());
  ASSERT_TRUE(db.Delete("gone").ok());
  ASSERT_TRUE(db.ForceFlush().ok());

  std::string value;
  EXPECT_TRUE(db.Get("gone", &value).IsNotFound());
}

TEST(ReadPathTest, NewerSSTableShadowsOlderOneForSameKey) {
  DBOptions opts;
  opts.data_dir = TempDataDir("shadowing_across_sstables");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  ASSERT_TRUE(db.Put("k", "old-value").ok());
  ASSERT_TRUE(db.ForceFlush().ok());
  ASSERT_TRUE(db.Put("k", "new-value").ok());
  ASSERT_TRUE(db.ForceFlush().ok());
  ASSERT_EQ(db.SSTableCount(), 2u);

  std::string value;
  ASSERT_TRUE(db.Get("k", &value).ok());
  EXPECT_EQ(value, "new-value");  // the newer (later-flushed) SSTable must win
}
