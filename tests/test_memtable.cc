#include "memtable/memtable.h"

#include <gtest/gtest.h>

using engine::MemTable;

TEST(MemTableTest, PutThenGet) {
  MemTable mt;
  mt.Put("k1", "v1", 1);
  std::string value;
  bool tombstone = false;
  ASSERT_TRUE(mt.Get("k1", &value, &tombstone));
  EXPECT_EQ(value, "v1");
  EXPECT_FALSE(tombstone);
}

TEST(MemTableTest, GetMissingKeyReturnsFalse) {
  MemTable mt;
  std::string value;
  bool tombstone = false;
  EXPECT_FALSE(mt.Get("nope", &value, &tombstone));
}

TEST(MemTableTest, DeleteCreatesTombstone) {
  MemTable mt;
  mt.Put("k1", "v1", 1);
  mt.Delete("k1", 2);
  std::string value;
  bool tombstone = false;
  ASSERT_TRUE(mt.Get("k1", &value, &tombstone));
  EXPECT_TRUE(tombstone);
}

TEST(MemTableTest, ApproxBytesGrowsWithDistinctKeys) {
  MemTable mt;
  EXPECT_EQ(mt.ApproxBytes(), 0u);
  mt.Put("abc", "12345", 1);  // 3 + 5 = 8 bytes
  EXPECT_EQ(mt.ApproxBytes(), 8u);
  mt.Put("xy", "1", 2);  // + 2 + 1 = 3 bytes
  EXPECT_EQ(mt.ApproxBytes(), 11u);
}

TEST(MemTableTest, ShouldFlushRespectsThreshold) {
  MemTable mt(/*flush_threshold_bytes=*/10);
  EXPECT_FALSE(mt.ShouldFlush());
  mt.Put("key", "0123456789", 1);  // 3 + 10 = 13 bytes >= 10
  EXPECT_TRUE(mt.ShouldFlush());
}

TEST(MemTableTest, ForEachYieldsSortedEntriesForCompaction) {
  MemTable mt;
  mt.Put("banana", "b", 1);
  mt.Put("apple", "a", 2);
  mt.Delete("cherry", 3);

  std::vector<std::string> keys;
  std::vector<bool> tombstones;
  mt.ForEach([&](const std::string& k, const engine::MemValue& v, uint64_t) {
    keys.push_back(k);
    tombstones.push_back(v.tombstone);
  });

  ASSERT_EQ(keys.size(), 3u);
  EXPECT_EQ(keys[0], "apple");
  EXPECT_EQ(keys[1], "banana");
  EXPECT_EQ(keys[2], "cherry");
  EXPECT_TRUE(tombstones[2]);
}
