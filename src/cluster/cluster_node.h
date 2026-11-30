#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "cluster/cluster_rpc.h"
#include "cluster/hash_ring.h"
#include "common/status.h"
#include "db/db.h"
#include "util/backoff.h"

namespace engine {

struct ClusterNodeOptions {
  std::string node_id;
  std::string listen_addr = "127.0.0.1:0";  // "host:0" binds an ephemeral port

  // Every node in the cluster, including this one. Membership is static: the
  // ring is built once from this list, so every node (and every client that
  // asks for the member list) computes identical routing.
  std::vector<std::string> member_ids;
  // Known "host:port" for members. This node's own address is filled in on
  // Start(); peers can also be supplied later via SetMemberAddress() (tests
  // and the in-process benchmark learn ephemeral ports only after starting).
  std::map<std::string, std::string> member_addrs;
  int virtual_nodes = 150;

  // This node's own local engine (WAL + MemTable + compaction + Buffer Pool
  // + object store). data_dir must be unique per node. object_key_prefix
  // defaults to "<node_id>-" so all nodes can share one bucket.
  DBOptions db;

  std::chrono::milliseconds rpc_timeout{1000};
  // Retry policy for forwarding to a peer: exponential backoff with full
  // jitter, the same algorithm the object-store client uses against a
  // throttled cloud. Defaults are much tighter than the cloud's (an intra-
  // cluster hop should recover in milliseconds, not seconds).
  ExponentialBackoff::Options forward_backoff{std::chrono::milliseconds(5), std::chrono::milliseconds(100), 5};

  std::chrono::milliseconds heartbeat_interval{500};
  int heartbeat_failures_to_mark_down = 2;

  // Per-request, colour-coded routing log lines (the demo). Turn off for
  // benchmarks, where thousands of lines per second would only slow it down.
  bool log_requests = true;
};

// One node of the multi-node cluster (Checkpoint 4).
//
// A node is a full single-node engine (Checkpoints 1-3: WAL, lock-free
// MemTable, background compaction to the object store, Buffer Pool on the
// read path) plus a cluster layer on top:
//
//   * ROUTING. A client can talk to ANY node. The node hashes the key onto
//     the consistent-hash ring (hash_ring.h) to find the owning node; if that
//     is itself it executes the operation on its own engine, otherwise it
//     forwards the request to the owner over the cluster transport (gRPC, or
//     the TCP fallback) and relays the answer. The owner always executes a
//     forwarded request locally and never re-routes it, so forwarding loops
//     are impossible even if two nodes ever disagreed about the ring.
//   * RESILIENCE. A forward that fails with a network error is retried with
//     exponential backoff + jitter (util/backoff.h). A background heartbeat
//     marks peers UP/DOWN; requests whose owner is DOWN fail fast with a clear
//     error instead of stalling for a full retry cycle.
//   * HEALTH. Info() reports the member table and request counters, which is
//     what the CLI's HEALTH command prints.
//
// What this deliberately does NOT do (and the demo says so): there is no
// replication, so a DOWN node's keys are unavailable until it restarts (its
// WAL recovers everything it had acknowledged), and membership is static --
// adding a node means restarting with a longer member list, with no
// automatic data migration. The ring's minimal-movement property is shown
// by the benchmark and tests; actually moving data is future work.
class ClusterNode : public ClusterRpcHandler {
 public:
  ClusterNode(ClusterNodeOptions opts, std::unique_ptr<ClusterServerTransport> server,
              std::shared_ptr<ClusterClientTransport> client);
  ~ClusterNode() override;

  ClusterNode(const ClusterNode&) = delete;
  ClusterNode& operator=(const ClusterNode&) = delete;

  // Opens the engine, starts listening, starts the heartbeat thread.
  Status Start();
  // Stops heartbeat + server, then closes the engine. Idempotent.
  Status Stop();

  // The "host:port" this node is actually listening on (valid after Start()).
  std::string address() const;
  void SetMemberAddress(const std::string& node_id, const std::string& address);

  // Client-facing operations: route to the owning node (maybe this one).
  RpcReply Put(const std::string& key, const std::string& value);
  RpcReply Get(const std::string& key);
  RpcReply Delete(const std::string& key);

  NodeInfo Info() const;

  const std::string& node_id() const { return opts_.node_id; }
  const ConsistentHashRing& ring() const { return ring_; }
  DB& db() { return db_; }

  // ClusterRpcHandler (called by the server transport's threads).
  RpcReply HandlePut(const std::string& key, const std::string& value,
                     const std::string& forwarded_from) override;
  RpcReply HandleGet(const std::string& key, const std::string& forwarded_from) override;
  RpcReply HandleDelete(const std::string& key, const std::string& forwarded_from) override;
  RpcReply HandleHeartbeat(const std::string& from_node_id) override;
  Status HandleInfo(NodeInfo* out) override;

 private:
  enum class PeerState { kUnknown, kUp, kDown };
  struct Member {
    std::string address;
    PeerState state = PeerState::kUnknown;
    int consecutive_failures = 0;
    bool heard = false;
    std::chrono::steady_clock::time_point last_ok{};
  };

  RpcReply LocalPut(const std::string& key, const std::string& value);
  RpcReply LocalGet(const std::string& key);
  RpcReply LocalDelete(const std::string& key);

  // Routes one client-facing operation: hash the key onto the ring; run
  // `local()` if this node owns it, otherwise forward with `remote(address)`.
  // Logs one line per request (when log_requests is on) saying where the key
  // hashed and what happened.
  template <typename LocalFn, typename RemoteFn>
  RpcReply Coordinate(const char* op, const std::string& key, LocalFn&& local, RemoteFn&& remote);

  // Calls `remote(address)`, retrying NetworkErrors with exponential backoff +
  // jitter. Fails fast, without retrying, if the owner is known to be DOWN.
  template <typename RemoteFn>
  RpcReply ForwardWithRetry(const std::string& owner, const char* op, const std::string& key,
                            RemoteFn&& remote);

  void HeartbeatLoop();
  void RecordHeartbeat(const std::string& peer_id, bool ok);

  ClusterNodeOptions opts_;
  std::string tag_;  // log tag, e.g. "Node[n1]"
  ConsistentHashRing ring_;
  DB db_;
  std::unique_ptr<ClusterServerTransport> server_;
  std::shared_ptr<ClusterClientTransport> client_;

  mutable std::shared_mutex members_mu_;
  std::map<std::string, Member> members_;

  std::thread heartbeat_thread_;
  std::mutex hb_mu_;
  std::condition_variable hb_cv_;
  std::atomic<bool> stop_hb_{false};

  std::atomic<bool> started_{false};
  std::atomic<bool> stopped_{false};

  std::atomic<uint64_t> client_requests_{0};
  std::atomic<uint64_t> served_locally_{0};
  std::atomic<uint64_t> forwarded_out_{0};
  std::atomic<uint64_t> received_forwarded_{0};
  std::atomic<uint64_t> forward_retries_{0};
  std::atomic<uint64_t> forward_failures_{0};
};

}  // namespace engine
