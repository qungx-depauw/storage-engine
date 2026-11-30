// Checkpoint 2's first two demo bullets: the background compaction thread
// serializing the MemTable into an immutable SSTable, and that SSTable
// making it to object storage (here, a fake ObjectStoreClient standing in
// for MinIO so this test doesn't need Docker running).
#include "db/db.h"

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <mutex>
#include <set>
#include <thread>

#include "storage/object_store.h"
#include "storage/sstable.h"

using engine::DB;
using engine::DBOptions;
using engine::MemTable;
using engine::ObjectStoreClient;
using engine::SSTable;
using engine::SSTableEntry;
using engine::Status;

namespace {

std::string TempDataDir(const std::string& name) {
  auto dir = std::filesystem::temp_directory_path() / "engine_compaction_tests" / name;
  std::filesystem::remove_all(dir);
  return dir.string();
}

// Records every PutObject call instead of touching the network -- lets the
// test assert the compaction thread actually tried to upload the flushed
// SSTable, with the right bucket/key/bytes, without depending on a live
// MinIO instance.
class RecordingObjectStore : public ObjectStoreClient {
 public:
  Status PutObject(const std::string& bucket, const std::string& key, const std::string& data) override {
    std::lock_guard<std::mutex> lock(mu_);
    puts_.push_back({bucket, key, data});
    return Status::OK();
  }
  Status GetObject(const std::string&, const std::string&, std::string*) override {
    return Status::NotFound();
  }
  Status DeleteObject(const std::string&, const std::string&) override { return Status::OK(); }

  struct Put {
    std::string bucket, key, data;
  };
  std::vector<Put> puts() const {
    std::lock_guard<std::mutex> lock(mu_);
    return puts_;
  }

 private:
  mutable std::mutex mu_;
  std::vector<Put> puts_;
};

bool WaitUntil(std::function<bool()> pred, std::chrono::milliseconds timeout) {
  auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return pred();
}

}  // namespace

TEST(CompactionTest, ForceFlushWritesAnSSTableAndUploadsIt) {
  DBOptions opts;
  opts.data_dir = TempDataDir("force_flush_uploads");
  RecordingObjectStore recorder;
  opts.object_store = &recorder;
  opts.object_store_bucket = "test-bucket";

  DB db;
  ASSERT_TRUE(db.Open(opts).ok());
  ASSERT_TRUE(db.Put("k1", "v1").ok());
  ASSERT_TRUE(db.Put("k2", "v2").ok());
  ASSERT_TRUE(db.Delete("k2").ok());

  EXPECT_EQ(db.SSTableCount(), 0u);
  ASSERT_TRUE(db.ForceFlush().ok());

  EXPECT_EQ(db.SSTableCount(), 1u);
  EXPECT_EQ(db.ApproxMemTableKeys(), 0u);  // fresh MemTable after the swap

  auto paths = db.FlushedSSTablePaths();
  ASSERT_EQ(paths.size(), 1u);
  std::vector<SSTableEntry> entries;
  ASSERT_TRUE(SSTable::Load(paths[0], &entries).ok());
  ASSERT_EQ(entries.size(), 2u);
  EXPECT_EQ(entries[0].key, "k1");
  EXPECT_FALSE(entries[0].tombstone);
  EXPECT_EQ(entries[1].key, "k2");
  EXPECT_TRUE(entries[1].tombstone);

  auto puts = recorder.puts();
  ASSERT_EQ(puts.size(), 1u);
  EXPECT_EQ(puts[0].bucket, "test-bucket");
  EXPECT_FALSE(puts[0].data.empty());
}

TEST(CompactionTest, ForceFlushOnEmptyMemTableIsANoOp) {
  DBOptions opts;
  opts.data_dir = TempDataDir("force_flush_empty");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  ASSERT_TRUE(db.ForceFlush().ok());
  EXPECT_EQ(db.SSTableCount(), 0u);
}

TEST(CompactionTest, BackgroundThreadFlushesAutomaticallyOnceThresholdCrossed) {
  DBOptions opts;
  opts.data_dir = TempDataDir("auto_flush");
  opts.memtable_flush_threshold_bytes = 256;  // tiny, so a handful of PUTs trips it
  opts.compaction_poll_interval = std::chrono::milliseconds(10);

  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  for (int i = 0; i < 20; ++i) {
    ASSERT_TRUE(db.Put("key-" + std::to_string(i), "a moderately sized value to grow bytes fast").ok());
  }

  bool flushed = WaitUntil([&] { return db.SSTableCount() >= 1; }, std::chrono::seconds(2));
  EXPECT_TRUE(flushed) << "expected background compaction thread to have flushed at least once";
}

TEST(CompactionTest, MultipleFlushesProduceDistinctSSTablesInManifestOrder) {
  DBOptions opts;
  opts.data_dir = TempDataDir("multi_flush");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  ASSERT_TRUE(db.Put("a", "1").ok());
  ASSERT_TRUE(db.ForceFlush().ok());
  ASSERT_TRUE(db.Put("b", "2").ok());
  ASSERT_TRUE(db.ForceFlush().ok());

  EXPECT_EQ(db.SSTableCount(), 2u);
  auto paths = db.FlushedSSTablePaths();
  ASSERT_EQ(paths.size(), 2u);
  EXPECT_NE(paths[0], paths[1]);

  std::vector<SSTableEntry> first, second;
  ASSERT_TRUE(SSTable::Load(paths[0], &first).ok());
  ASSERT_TRUE(SSTable::Load(paths[1], &second).ok());
  EXPECT_EQ(first[0].key, "a");
  EXPECT_EQ(second[0].key, "b");
}

TEST(CompactionTest, ManifestSurvivesRestartAndSSTableCountIsRecovered) {
  DBOptions opts;
  opts.data_dir = TempDataDir("manifest_restart");
  {
    DB db;
    ASSERT_TRUE(db.Open(opts).ok());
    ASSERT_TRUE(db.Put("a", "1").ok());
    ASSERT_TRUE(db.ForceFlush().ok());
    ASSERT_TRUE(db.Put("b", "2").ok());
    ASSERT_TRUE(db.ForceFlush().ok());
    db.Close();
  }
  {
    DB db;
    ASSERT_TRUE(db.Open(opts).ok());
    EXPECT_EQ(db.SSTableCount(), 2u);
    // A third flush after reopening must not collide with the recovered
    // SSTable ids/filenames.
    ASSERT_TRUE(db.Put("c", "3").ok());
    ASSERT_TRUE(db.ForceFlush().ok());
    EXPECT_EQ(db.SSTableCount(), 3u);
    auto paths = db.FlushedSSTablePaths();
    std::set<std::string> unique_paths(paths.begin(), paths.end());
    EXPECT_EQ(unique_paths.size(), 3u);
  }
}

TEST(CompactionTest, PutDeleteAndGetStayCorrectWhileBackgroundFlushingConcurrently) {
  DBOptions opts;
  opts.data_dir = TempDataDir("concurrent_with_flush");
  opts.memtable_flush_threshold_bytes = 512;
  opts.compaction_poll_interval = std::chrono::milliseconds(5);

  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  constexpr int kThreads = 4;
  constexpr int kPerThread = 150;
  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kPerThread; ++i) {
        std::string key = "t" + std::to_string(t) + "-" + std::to_string(i);
        ASSERT_TRUE(db.Put(key, "v" + std::to_string(i)).ok());
      }
    });
  }
  for (auto& th : threads) th.join();

  // Every key written must still be readable, whether it's still sitting in
  // the live MemTable or got swept out into a flushed SSTable along the way
  // -- this checks both that the memtable_mu_ swap under concurrent
  // background flushing never drops/corrupts a write that was already
  // durably WAL'd, AND (Checkpoint 3) that Get()'s SSTable/Buffer-Pool
  // fallback actually finds everything that got flushed out from under it.
  int found = 0;
  for (int t = 0; t < kThreads; ++t) {
    for (int i = 0; i < kPerThread; ++i) {
      std::string key = "t" + std::to_string(t) + "-" + std::to_string(i);
      std::string value;
      Status s = db.Get(key, &value);
      ASSERT_TRUE(s.ok()) << "missing " << key << ": " << s.ToString();
      EXPECT_EQ(value, "v" + std::to_string(i));
      ++found;
    }
  }
  EXPECT_EQ(found, kThreads * kPerThread);
  // At minimum, something got flushed (or the SSTable-fallback half of this
  // test wasn't exercised at all).
  EXPECT_GT(db.SSTableCount(), 0u);
}
