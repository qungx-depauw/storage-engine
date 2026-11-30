// Checkpoint 4 tests: multi-node cluster over real loopback sockets, run once
// per available transport (tcp always; grpc when built in).
#include <gtest/gtest.h>

#include <atomic>
#include <map>
#include <thread>

#include "cluster/cluster_rpc.h"
#include "cluster/local_cluster.h"
#include "cluster/wire.h"

using namespace engine;

namespace {

LocalCluster::Options Opts(const std::string& transport, const std::string& name, int nodes = 3) {
  LocalCluster::Options o;
  o.nodes = nodes;
  o.transport = transport;
  o.base_dir = "/tmp/engine_cluster_test_" + name + "_" + transport;
  return o;
}

}  // namespace

TEST(WireTest, NodeInfoRoundTrips) {
  NodeInfo in;
  in.node_id = "n2";
  in.virtual_nodes = 150;
  in.members = {{"n1", "127.0.0.1:7001", "UP", 12, false}, {"n2", "127.0.0.1:7002", "SELF", 0, true}};
  in.client_requests = 11;
  in.served_locally = 7;
  in.forwarded_out = 4;
  in.received_forwarded = 3;
  in.forward_retries = 2;
  in.forward_failures = 1;
  in.memtable_keys = 99;
  in.sstables = 5;
  in.cache_hits = 8;
  in.cache_misses = 9;
  WireWriter w;
  EncodeNodeInfo(&w, in);
  std::string bytes = w.Take();
  WireReader r(bytes.data(), bytes.size());
  NodeInfo out;
  ASSERT_TRUE(DecodeNodeInfo(&r, &out));
  EXPECT_EQ(out.node_id, "n2");
  ASSERT_EQ(out.members.size(), 2u);
  EXPECT_EQ(out.members[0].address, "127.0.0.1:7001");
  EXPECT_TRUE(out.members[1].is_self);
  EXPECT_EQ(out.cache_misses, 9u);
  EXPECT_EQ(out.sstables, 5u);
}

TEST(WireTest, TruncatedInputIsRejectedNotCrashed) {
  NodeInfo in;
  in.node_id = "n1";
  WireWriter w;
  EncodeNodeInfo(&w, in);
  std::string bytes = w.Take();
  for (size_t cut = 0; cut + 1 < bytes.size(); ++cut) {
    WireReader r(bytes.data(), cut);
    NodeInfo out;
    EXPECT_FALSE(DecodeNodeInfo(&r, &out)) << "cut=" << cut;
  }
}

class ClusterTest : public ::testing::TestWithParam<std::string> {};

TEST_P(ClusterTest, WriteViaAnyNodeReadViaEveryNode) {
  LocalCluster c(Opts(GetParam(), "rw"));
  ASSERT_TRUE(c.Start().ok());
  for (int i = 0; i < 60; ++i) {
    RpcReply r = c.node(static_cast<size_t>(i) % 3).Put("k" + std::to_string(i), "v" + std::to_string(i));
    ASSERT_TRUE(r.status.ok()) << r.status.ToString();
  }
  for (int i = 0; i < 60; ++i) {
    for (size_t n = 0; n < 3; ++n) {
      RpcReply r = c.node(n).Get("k" + std::to_string(i));
      ASSERT_TRUE(r.status.ok()) << "key k" << i << " via node " << n << ": " << r.status.ToString();
      EXPECT_EQ(r.value, "v" + std::to_string(i));
    }
  }
}

TEST_P(ClusterTest, EachKeyLivesOnlyOnItsRingOwner) {
  LocalCluster c(Opts(GetParam(), "owner"));
  ASSERT_TRUE(c.Start().ok());
  std::map<std::string, int> per_node;
  for (int i = 0; i < 90; ++i) {
    const std::string key = "user:" + std::to_string(i);
    ASSERT_TRUE(c.node(0).Put(key, "x").status.ok());
    const std::string owner = c.node(0).ring().Route(key);
    ++per_node[owner];
    for (size_t n = 0; n < 3; ++n) {
      std::string v;
      Status s = c.node(n).db().Get(key, &v);  // bypass routing: inspect the local engine directly
      if (c.id(n) == owner) {
        EXPECT_TRUE(s.ok()) << key << " missing on its owner " << owner;
      } else {
        EXPECT_TRUE(s.IsNotFound()) << key << " wrongly present on " << c.id(n);
      }
    }
  }
  EXPECT_EQ(per_node.size(), 3u) << "every node should own some keys";
}

TEST_P(ClusterTest, DeleteAndNotFoundPropagate) {
  LocalCluster c(Opts(GetParam(), "del"));
  ASSERT_TRUE(c.Start().ok());
  ASSERT_TRUE(c.node(0).Put("gone", "soon").status.ok());
  ASSERT_TRUE(c.node(1).Get("gone").status.ok());
  ASSERT_TRUE(c.node(2).Delete("gone").status.ok());
  for (size_t n = 0; n < 3; ++n) EXPECT_TRUE(c.node(n).Get("gone").status.IsNotFound());
  EXPECT_TRUE(c.node(0).Get("never-existed").status.IsNotFound());
}

TEST_P(ClusterTest, InjectedNetworkFaultsAreAbsorbedByBackoffRetries) {
  auto o = Opts(GetParam(), "fault");
  o.rpc_fault_rate = 0.2;
  LocalCluster c(o);
  ASSERT_TRUE(c.Start().ok());
  int failures = 0;
  for (int i = 0; i < 300; ++i) {
    const std::string key = "f" + std::to_string(i);
    if (!c.node(static_cast<size_t>(i) % 3).Put(key, "v").status.ok()) ++failures;
  }
  for (int i = 0; i < 300; ++i) {
    RpcReply r = c.node(static_cast<size_t>(i + 1) % 3).Get("f" + std::to_string(i));
    if (!r.status.ok()) ++failures;
  }
  EXPECT_GT(c.injected_rpc_faults(), 30u) << "the fault injector should actually have fired";
  EXPECT_EQ(failures, 0) << "6 attempts at 20% loss leave ~0.006% residual failure per forward";
  uint64_t retries = 0;
  for (size_t n = 0; n < 3; ++n) retries += c.node(n).Info().forward_retries;
  EXPECT_GT(retries, 0u);
}

TEST_P(ClusterTest, StoreFaultsAreAbsorbedByObjectStoreRetries) {
  auto o = Opts(GetParam(), "storefault");
  o.store_fault_rate = 0.4;
  o.memtable_flush_threshold_bytes = 4 * 1024;
  LocalCluster c(o);
  ASSERT_TRUE(c.Start().ok());
  std::string big(512, 'z');
  for (int i = 0; i < 200; ++i) ASSERT_TRUE(c.node(0).Put("s" + std::to_string(i), big).status.ok());
  for (size_t n = 0; n < 3; ++n) c.node(n).db().ForceFlush();
  for (int i = 0; i < 200; ++i) ASSERT_TRUE(c.node(1).Get("s" + std::to_string(i)).status.ok());
  EXPECT_GT(c.injected_store_faults(), 0u);
}

TEST_P(ClusterTest, DownOwnerFailsFastAndRecoversAfterRestart) {
  LocalCluster c(Opts(GetParam(), "down"));
  ASSERT_TRUE(c.Start().ok());
  // Find a key owned by n3 and one owned by n1, written while all nodes are up.
  std::string k3, k1;
  for (int i = 0; (k3.empty() || k1.empty()) && i < 1000; ++i) {
    std::string k = "probe" + std::to_string(i);
    std::string o = c.node(0).ring().Route(k);
    if (o == "n3" && k3.empty()) k3 = k;
    if (o == "n1" && k1.empty()) k1 = k;
  }
  ASSERT_FALSE(k3.empty());
  ASSERT_FALSE(k1.empty());
  ASSERT_TRUE(c.node(0).Put(k3, "durable").status.ok());
  ASSERT_TRUE(c.node(0).Put(k1, "local").status.ok());

  c.StopNode(2);
  // Give the heartbeat time to mark n3 DOWN (2 misses at 200ms).
  std::this_thread::sleep_for(std::chrono::milliseconds(900));

  auto t0 = std::chrono::steady_clock::now();
  RpcReply r = c.node(0).Get(k3);
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
  EXPECT_TRUE(r.status.IsNetworkError()) << r.status.ToString();
  EXPECT_LT(ms, 100) << "a DOWN owner must fail fast, not burn a retry cycle";
  // Keys owned by live nodes are unaffected.
  EXPECT_TRUE(c.node(1).Get(k1).status.ok());

  ASSERT_TRUE(c.RestartNode(2).ok());
  std::this_thread::sleep_for(std::chrono::milliseconds(900));  // heartbeat notices n3 is back
  RpcReply back = c.node(0).Get(k3);
  ASSERT_TRUE(back.status.ok()) << back.status.ToString();
  EXPECT_EQ(back.value, "durable") << "WAL replay must restore acknowledged writes";
}

TEST_P(ClusterTest, ConcurrentClientsAreConsistent) {
  LocalCluster c(Opts(GetParam(), "conc"));
  ASSERT_TRUE(c.Start().ok());
  std::atomic<int> bad{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 8; ++t) {
    ts.emplace_back([&, t] {
      for (int i = 0; i < 100; ++i) {
        std::string key = "t" + std::to_string(t) + "-" + std::to_string(i);
        if (!c.node(static_cast<size_t>(t) % 3).Put(key, key).status.ok()) ++bad;
        RpcReply r = c.node(static_cast<size_t>(t + 1) % 3).Get(key);
        if (!r.status.ok() || r.value != key) ++bad;
      }
    });
  }
  for (auto& th : ts) th.join();
  EXPECT_EQ(bad.load(), 0);
}

static std::vector<std::string> Transports() { return AvailableTransports(); }
INSTANTIATE_TEST_SUITE_P(Transports, ClusterTest, ::testing::ValuesIn(Transports()),
                         [](const ::testing::TestParamInfo<std::string>& i) { return i.param; });
