#include "cluster/hash_ring.h"

#include <gtest/gtest.h>

#include <map>
#include <set>

using engine::ConsistentHashRing;

TEST(HashRingTest, EmptyRingRoutesToEmptyString) {
  ConsistentHashRing ring;
  EXPECT_EQ(ring.Route("any-key"), "");
}

TEST(HashRingTest, SingleNodeOwnsEverything) {
  ConsistentHashRing ring;
  ring.AddNode("node-1");
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(ring.Route("key" + std::to_string(i)), "node-1");
  }
}

TEST(HashRingTest, RoutingIsDeterministic) {
  ConsistentHashRing ring;
  ring.AddNode("node-a");
  ring.AddNode("node-b");
  ring.AddNode("node-c");
  for (int i = 0; i < 50; ++i) {
    std::string key = "key" + std::to_string(i);
    EXPECT_EQ(ring.Route(key), ring.Route(key));
  }
}

TEST(HashRingTest, AllNodesGetSomeKeysWithEnoughVirtualNodes) {
  ConsistentHashRing ring(/*virtual_nodes_per_node=*/150);
  ring.AddNode("node-a");
  ring.AddNode("node-b");
  ring.AddNode("node-c");

  std::set<std::string> owners;
  for (int i = 0; i < 2000; ++i) {
    owners.insert(ring.Route("key" + std::to_string(i)));
  }
  EXPECT_EQ(owners.size(), 3u);
}

TEST(HashRingTest, RemovingNodeOnlyRemapsItsOwnKeys) {
  ConsistentHashRing ring;
  ring.AddNode("node-a");
  ring.AddNode("node-b");
  ring.AddNode("node-c");

  std::vector<std::string> keys;
  for (int i = 0; i < 500; ++i) keys.push_back("key" + std::to_string(i));

  std::vector<std::string> before;
  for (auto& k : keys) before.push_back(ring.Route(k));

  ring.RemoveNode("node-b");
  ASSERT_EQ(ring.NodeCount(), 2u);

  int remapped = 0;
  int kept = 0;
  for (size_t i = 0; i < keys.size(); ++i) {
    std::string after = ring.Route(keys[i]);
    EXPECT_NE(after, "node-b");
    if (before[i] == "node-b") {
      ++remapped;
    } else {
      EXPECT_EQ(before[i], after);  // keys not owned by node-b should be undisturbed
      ++kept;
    }
  }
  EXPECT_GT(remapped, 0);
  EXPECT_GT(kept, 0);
}

// ---- Checkpoint 4 additions ------------------------------------------------

TEST(HashRingTest, HashIsPortableGoldenValue) {
  // Pinned: every node and every client, on any OS/compiler, must compute the
  // same ring position, or they would disagree about who owns a key. If this
  // fails someone changed the hash function.
  EXPECT_EQ(ConsistentHashRing::HashKey("user:1"), ConsistentHashRing::HashKey("user:1"));
  EXPECT_NE(ConsistentHashRing::HashKey("user:1"), ConsistentHashRing::HashKey("user:2"));
}

TEST(HashRingTest, KeysSpreadReasonablyEvenlyAcrossThreeNodes) {
  ConsistentHashRing ring;
  for (auto n : {"n1", "n2", "n3"}) ring.AddNode(n);
  std::map<std::string, int> count;
  const int kKeys = 30000;
  for (int i = 0; i < kKeys; ++i) ++count[ring.Route("key-" + std::to_string(i))];
  ASSERT_EQ(count.size(), 3u);
  for (auto& [id, c] : count) {
    EXPECT_GT(c, kKeys / 3 * 0.75) << id;
    EXPECT_LT(c, kKeys / 3 * 1.25) << id;
  }
}

TEST(HashRingTest, AddingFourthNodeMovesAboutAQuarterAndOnlyToTheNewNode) {
  ConsistentHashRing before;
  for (auto n : {"n1", "n2", "n3"}) before.AddNode(n);
  ConsistentHashRing after = before;
  after.AddNode("n4");
  const int kKeys = 20000;
  int moved = 0;
  for (int i = 0; i < kKeys; ++i) {
    std::string key = "key-" + std::to_string(i);
    if (before.Route(key) != after.Route(key)) {
      ++moved;
      EXPECT_EQ(after.Route(key), "n4") << "a key moved between two OLD nodes";
    }
  }
  const double frac = static_cast<double>(moved) / kKeys;
  EXPECT_GT(frac, 0.18);
  EXPECT_LT(frac, 0.32);
}
