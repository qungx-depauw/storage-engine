#include "storage/buffer_pool.h"

#include <gtest/gtest.h>

using engine::BufferPool;

TEST(BufferPoolTest, MissOnEmptyPool) {
  BufferPool pool(4);
  std::string out;
  EXPECT_FALSE(pool.Get("block1", &out));
}

TEST(BufferPoolTest, PutThenGetHits) {
  BufferPool pool(4);
  pool.Put("block1", "data1");
  std::string out;
  ASSERT_TRUE(pool.Get("block1", &out));
  EXPECT_EQ(out, "data1");
}

TEST(BufferPoolTest, EvictsWhenOverCapacityUsingClock) {
  BufferPool pool(2);
  pool.Put("a", "1");
  pool.Put("b", "2");
  EXPECT_EQ(pool.Size(), 2u);

  // Reference "a" so it gets a second chance and "b" is the one evicted.
  std::string out;
  ASSERT_TRUE(pool.Get("a", &out));

  pool.Put("c", "3");  // triggers eviction since pool is full
  EXPECT_EQ(pool.Size(), 2u);
  EXPECT_TRUE(pool.Get("a", &out));   // survived (was referenced)
  EXPECT_TRUE(pool.Get("c", &out));   // just inserted
  // "b" was not referenced before the eviction sweep, so it should be gone.
  EXPECT_FALSE(pool.Get("b", &out));
}

TEST(BufferPoolTest, UpdatingExistingKeyDoesNotGrowSize) {
  BufferPool pool(2);
  pool.Put("a", "1");
  pool.Put("a", "2");
  EXPECT_EQ(pool.Size(), 1u);
  std::string out;
  ASSERT_TRUE(pool.Get("a", &out));
  EXPECT_EQ(out, "2");
}

TEST(BufferPoolTest, ZeroCapacityPoolNeverCaches) {
  BufferPool pool(0);
  pool.Put("a", "1");
  std::string out;
  EXPECT_FALSE(pool.Get("a", &out));
}
