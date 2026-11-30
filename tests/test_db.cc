#include "db/db.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <thread>
#include <vector>

using engine::DB;
using engine::DBOptions;

namespace {
std::string TempDataDir(const std::string& name) {
  auto dir = std::filesystem::temp_directory_path() / "engine_db_tests" / name;
  std::filesystem::remove_all(dir);
  return dir.string();
}
}  // namespace

TEST(DBTest, PutGetDelete) {
  DBOptions opts;
  opts.data_dir = TempDataDir("put_get_delete");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  ASSERT_TRUE(db.Put("k1", "v1").ok());
  std::string value;
  ASSERT_TRUE(db.Get("k1", &value).ok());
  EXPECT_EQ(value, "v1");

  ASSERT_TRUE(db.Delete("k1").ok());
  EXPECT_TRUE(db.Get("k1", &value).IsNotFound());
}

TEST(DBTest, GetOnMissingKeyIsNotFound) {
  DBOptions opts;
  opts.data_dir = TempDataDir("missing_key");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());
  std::string value;
  EXPECT_TRUE(db.Get("nope", &value).IsNotFound());
}

TEST(DBTest, EmptyKeyIsRejected) {
  DBOptions opts;
  opts.data_dir = TempDataDir("empty_key");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());
  EXPECT_TRUE(db.Put("", "v").code() == engine::Status::Code::kInvalidArgument);
}

TEST(DBTest, RecoversStateAfterRestartViaWalReplay) {
  DBOptions opts;
  opts.data_dir = TempDataDir("recovery");

  {
    DB db;
    ASSERT_TRUE(db.Open(opts).ok());
    ASSERT_TRUE(db.Put("a", "1").ok());
    ASSERT_TRUE(db.Put("b", "2").ok());
    ASSERT_TRUE(db.Delete("a").ok());
    ASSERT_TRUE(db.Put("c", "3").ok());
    db.Close();
  }

  // Reopen: everything should be reconstructed purely from the WAL.
  {
    DB db;
    ASSERT_TRUE(db.Open(opts).ok());
    std::string value;
    EXPECT_TRUE(db.Get("a", &value).IsNotFound());  // tombstoned
    ASSERT_TRUE(db.Get("b", &value).ok());
    EXPECT_EQ(value, "2");
    ASSERT_TRUE(db.Get("c", &value).ok());
    EXPECT_EQ(value, "3");
  }
}

TEST(DBTest, NewWritesAfterRecoveryDoNotCollideWithRecoveredSequenceNumbers) {
  DBOptions opts;
  opts.data_dir = TempDataDir("seq_continuity");
  {
    DB db;
    ASSERT_TRUE(db.Open(opts).ok());
    ASSERT_TRUE(db.Put("k", "old").ok());
    db.Close();
  }
  {
    DB db;
    ASSERT_TRUE(db.Open(opts).ok());
    ASSERT_TRUE(db.Put("k", "new").ok());  // must win over the recovered "old"
    std::string value;
    ASSERT_TRUE(db.Get("k", &value).ok());
    EXPECT_EQ(value, "new");
  }
}

TEST(DBTest, ConcurrentPutsFromMultipleThreadsAllDurableAndReadable) {
  DBOptions opts;
  opts.data_dir = TempDataDir("concurrent_puts");
  DB db;
  ASSERT_TRUE(db.Open(opts).ok());

  constexpr int kThreads = 4;
  constexpr int kPerThread = 200;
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

  for (int t = 0; t < kThreads; ++t) {
    for (int i = 0; i < kPerThread; ++i) {
      std::string key = "t" + std::to_string(t) + "-" + std::to_string(i);
      std::string value;
      ASSERT_TRUE(db.Get(key, &value).ok()) << "missing " << key;
      EXPECT_EQ(value, "v" + std::to_string(i));
    }
  }
}
