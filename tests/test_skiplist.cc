#include "memtable/skiplist.h"

#include <gtest/gtest.h>

#include <atomic>
#include <numeric>
#include <set>
#include <thread>
#include <vector>

using engine::LockFreeSkipList;

TEST(SkipListTest, InsertAndGetSingleThreaded) {
  LockFreeSkipList<int> list;
  EXPECT_TRUE(list.Insert("a", 1, 1));
  EXPECT_TRUE(list.Insert("b", 2, 2));
  EXPECT_TRUE(list.Insert("c", 3, 3));

  LockFreeSkipList<int>::Entry e;
  ASSERT_TRUE(list.Get("a", &e));
  EXPECT_EQ(e.value, 1);
  ASSERT_TRUE(list.Get("b", &e));
  EXPECT_EQ(e.value, 2);
  EXPECT_FALSE(list.Get("missing", &e));
}

TEST(SkipListTest, GetOnEmptyListReturnsFalse) {
  LockFreeSkipList<int> list;
  LockFreeSkipList<int>::Entry e;
  EXPECT_FALSE(list.Get("anything", &e));
}

TEST(SkipListTest, HigherSequenceNumberWins) {
  LockFreeSkipList<int> list;
  ASSERT_TRUE(list.Insert("k", 100, 5));
  // Lower seq should NOT overwrite a higher one (out-of-order arrival).
  EXPECT_FALSE(list.Insert("k", 999, 3));
  LockFreeSkipList<int>::Entry e;
  ASSERT_TRUE(list.Get("k", &e));
  EXPECT_EQ(e.value, 100);

  // Higher seq should overwrite.
  EXPECT_TRUE(list.Insert("k", 200, 10));
  ASSERT_TRUE(list.Get("k", &e));
  EXPECT_EQ(e.value, 200);
}

TEST(SkipListTest, EqualSequenceNumberDoesNotOverwrite) {
  LockFreeSkipList<int> list;
  ASSERT_TRUE(list.Insert("k", 1, 5));
  EXPECT_FALSE(list.Insert("k", 2, 5));
  LockFreeSkipList<int>::Entry e;
  ASSERT_TRUE(list.Get("k", &e));
  EXPECT_EQ(e.value, 1);
}

TEST(SkipListTest, ForEachVisitsKeysInSortedOrder) {
  LockFreeSkipList<int> list;
  std::vector<std::string> keys = {"banana", "apple", "cherry", "date", "apricot"};
  uint64_t seq = 1;
  for (auto& k : keys) list.Insert(k, 1, seq++);

  std::vector<std::string> visited;
  list.ForEach([&](const std::string& k, int, uint64_t) { visited.push_back(k); });

  std::vector<std::string> expected = keys;
  std::sort(expected.begin(), expected.end());
  EXPECT_EQ(visited, expected);
}

TEST(SkipListTest, ApproxSizeCountsDistinctKeys) {
  LockFreeSkipList<int> list;
  list.Insert("a", 1, 1);
  list.Insert("b", 1, 2);
  list.Insert("a", 2, 3);  // update, not a new key
  EXPECT_EQ(list.ApproxSize(), 2u);
}

// --- Concurrency stress tests -------------------------------------------
//
// These are exactly the kind of test that should also be run under
// ThreadSanitizer (see the top-level build: cmake -DENGINE_ENABLE_TSAN=ON)
// to catch data races that happen to not manifest as visible corruption on
// a given run.

TEST(SkipListTest, ConcurrentInsertsOfDistinctKeysAllSucceed) {
  LockFreeSkipList<int> list;
  constexpr int kThreads = 8;
  constexpr int kPerThread = 2000;

  std::vector<std::thread> threads;
  std::atomic<uint64_t> seq_counter{1};
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kPerThread; ++i) {
        std::string key = "t" + std::to_string(t) + "-" + std::to_string(i);
        uint64_t seq = seq_counter.fetch_add(1, std::memory_order_relaxed);
        list.Insert(key, t * 100000 + i, seq);
      }
    });
  }
  for (auto& th : threads) th.join();

  EXPECT_EQ(list.ApproxSize(), static_cast<size_t>(kThreads) * kPerThread);

  // Spot-check every key is retrievable with the correct value.
  for (int t = 0; t < kThreads; ++t) {
    for (int i = 0; i < kPerThread; i += 137) {  // sample, not exhaustive, keeps test fast
      std::string key = "t" + std::to_string(t) + "-" + std::to_string(i);
      LockFreeSkipList<int>::Entry e;
      ASSERT_TRUE(list.Get(key, &e)) << "missing key " << key;
      EXPECT_EQ(e.value, t * 100000 + i);
    }
  }
}

TEST(SkipListTest, ConcurrentUpdatesOfSameKeyConvergeToHighestSeq) {
  LockFreeSkipList<int> list;
  constexpr int kThreads = 8;
  constexpr int kWritesPerThread = 5000;

  std::vector<std::thread> threads;
  std::atomic<uint64_t> seq_counter{1};
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&] {
      for (int i = 0; i < kWritesPerThread; ++i) {
        uint64_t seq = seq_counter.fetch_add(1, std::memory_order_relaxed);
        list.Insert("shared-key", static_cast<int>(seq), seq);
      }
    });
  }
  for (auto& th : threads) th.join();

  uint64_t max_seq = seq_counter.load() - 1;
  LockFreeSkipList<int>::Entry e;
  ASSERT_TRUE(list.Get("shared-key", &e));
  EXPECT_EQ(e.seq, max_seq);
  EXPECT_EQ(static_cast<uint64_t>(e.value), max_seq);
  EXPECT_EQ(list.ApproxSize(), 1u);  // still exactly one node for this key
}

TEST(SkipListTest, ConcurrentReadersDuringWritesNeverCrashOrSeeGarbage) {
  LockFreeSkipList<int> list;
  constexpr int kKeys = 500;
  for (int i = 0; i < kKeys; ++i) {
    list.Insert("key" + std::to_string(i), i, static_cast<uint64_t>(i + 1));
  }

  std::atomic<bool> stop{false};
  std::atomic<uint64_t> seq_counter{kKeys + 1};

  std::vector<std::thread> readers;
  for (int r = 0; r < 4; ++r) {
    readers.emplace_back([&] {
      while (!stop.load(std::memory_order_relaxed)) {
        for (int i = 0; i < kKeys; ++i) {
          LockFreeSkipList<int>::Entry e;
          if (list.Get("key" + std::to_string(i), &e)) {
            // Value should always be a plausible int written by a writer;
            // mainly we're checking this never crashes/UB's under TSAN/ASAN.
            EXPECT_GE(e.value, 0);
          }
        }
      }
    });
  }

  std::vector<std::thread> writers;
  for (int w = 0; w < 4; ++w) {
    writers.emplace_back([&, w] {
      for (int i = 0; i < 2000; ++i) {
        int key_idx = (w * 37 + i) % kKeys;
        uint64_t seq = seq_counter.fetch_add(1, std::memory_order_relaxed);
        list.Insert("key" + std::to_string(key_idx), static_cast<int>(seq), seq);
      }
    });
  }
  for (auto& th : writers) th.join();
  stop.store(true, std::memory_order_relaxed);
  for (auto& th : readers) th.join();
}
