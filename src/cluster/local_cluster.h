#pragma once

#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "cluster/cluster_node.h"
#include "cluster/fault_injection.h"
#include "cluster/transport_factory.h"
#include "storage/object_store.h"

namespace engine {

// N cluster nodes in one process, each with a real RPC server on a loopback
// port (gRPC or TCP -- real sockets either way, so forwarding really crosses a
// network stack). Used by the cluster tests and the final benchmark; the demo
// itself runs one engine_node *process* per terminal instead.
//
// Fault injection is layered in exactly where a real failure would occur:
//   * rpc_fault_rate   -- each node's outgoing forwards go through a
//     FlakyClientTransport (dropped requests and lost replies);
//   * store_fault_rate -- each node's object store is wrapped in a
//     ProbabilisticFlakyObjectStore *under* RetryingObjectStore, so the
//     exponential-backoff-and-jitter retry path is what absorbs it.
class LocalCluster {
 public:
  struct Options {
    int nodes = 3;
    std::string base_dir;
    std::string transport = "tcp";
    double rpc_fault_rate = 0.0;
    double store_fault_rate = 0.0;
    bool log_requests = false;
    size_t memtable_flush_threshold_bytes = 1 << 20;
    size_t buffer_pool_capacity = 8;
    std::chrono::milliseconds heartbeat_interval{200};
    std::chrono::milliseconds rpc_timeout{1000};
    ExponentialBackoff::Options forward_backoff{std::chrono::milliseconds(2), std::chrono::milliseconds(50), 6};
    ExponentialBackoff::Options store_backoff{std::chrono::milliseconds(1), std::chrono::milliseconds(20), 8};
  };

  explicit LocalCluster(Options o) : o_(std::move(o)) {
    std::filesystem::remove_all(o_.base_dir);
    for (int i = 0; i < o_.nodes; ++i) ids_.push_back("n" + std::to_string(i + 1));
    slots_.resize(static_cast<size_t>(o_.nodes));
  }
  ~LocalCluster() { StopAll(); }

  // Starts every node (ephemeral ports), then tells each about the others.
  Status Start() {
    for (size_t i = 0; i < slots_.size(); ++i) {
      Status s = StartNode(i, "127.0.0.1:0");
      if (!s.ok()) return s;
    }
    for (size_t i = 0; i < slots_.size(); ++i) addrs_[ids_[i]] = slots_[i].node->address();
    for (auto& slot : slots_)
      for (size_t j = 0; j < ids_.size(); ++j) slot.node->SetMemberAddress(ids_[j], addrs_[ids_[j]]);
    return Status::OK();
  }

  // Stops node i (its data stays on disk). RestartNode() brings it back on the
  // same port, so peers' address tables stay valid, and WAL replay restores it.
  void StopNode(size_t i) {
    if (slots_[i].node) slots_[i].node->Stop();
  }
  Status RestartNode(size_t i) {
    slots_[i].node.reset();
    Status s = StartNode(i, addrs_[ids_[i]]);
    if (!s.ok()) return s;
    for (size_t j = 0; j < ids_.size(); ++j) slots_[i].node->SetMemberAddress(ids_[j], addrs_[ids_[j]]);
    return Status::OK();
  }
  void StopAll() {
    for (auto& s : slots_)
      if (s.node) s.node->Stop();
    for (auto& s : slots_) s.node.reset();
  }

  size_t size() const { return slots_.size(); }
  ClusterNode& node(size_t i) { return *slots_[i].node; }
  const std::string& id(size_t i) const { return ids_[i]; }
  const std::string& address(size_t i) const { return addrs_.at(ids_[i]); }
  const std::vector<std::string>& ids() const { return ids_; }

  uint64_t injected_rpc_faults() const {
    uint64_t t = 0;
    for (auto& s : slots_) t += s.flaky_rpc ? s.flaky_rpc->injected_failures() : 0;
    return t;
  }
  uint64_t injected_store_faults() const {
    uint64_t t = 0;
    for (auto& s : slots_) t += s.flaky_store ? s.flaky_store->injected_failures() : 0;
    return t;
  }
  // Runtime control, so a benchmark can load data fault-free and then turn faults on.
  void SetRpcFaultRate(double r) {
    for (auto& s : slots_) if (s.flaky_rpc) s.flaky_rpc->set_failure_rate(r);
  }
  void SetStoreFaultRate(double r) {
    for (auto& s : slots_) if (s.flaky_store) s.flaky_store->set_failure_rate(r);
  }

 private:
  struct Slot {
    std::unique_ptr<LocalFsObjectStore> fs;
    std::unique_ptr<ProbabilisticFlakyObjectStore> flaky_store;
    std::unique_ptr<RetryingObjectStore> retrying;
    std::shared_ptr<FlakyClientTransport> flaky_rpc;
    std::unique_ptr<ClusterNode> node;
  };

  Status StartNode(size_t i, const std::string& listen) {
    Slot& s = slots_[i];
    std::string err;
    auto server = MakeServerTransport(o_.transport, &err);
    auto inner = MakeClientTransport(o_.transport, &err);
    if (!server || !inner) return Status::InvalidArgument(err);
    if (!s.flaky_rpc) s.flaky_rpc = std::make_shared<FlakyClientTransport>(inner, o_.rpc_fault_rate);
    if (!s.fs) {
      const std::string dir = o_.base_dir + "/" + ids_[i];
      s.fs = std::make_unique<LocalFsObjectStore>(dir + "/objectstore");
      s.flaky_store = std::make_unique<ProbabilisticFlakyObjectStore>(s.fs.get(), o_.store_fault_rate);
      s.retrying = std::make_unique<RetryingObjectStore>(s.flaky_store.get(), o_.store_backoff);
    }
    ClusterNodeOptions c;
    c.node_id = ids_[i];
    c.listen_addr = listen;
    c.member_ids = ids_;
    for (auto& id : ids_) c.member_addrs[id] = addrs_.count(id) ? addrs_[id] : "127.0.0.1:1";
    c.db.data_dir = o_.base_dir + "/" + ids_[i];
    c.db.memtable_flush_threshold_bytes = o_.memtable_flush_threshold_bytes;
    c.db.object_store = s.retrying.get();
    c.db.buffer_pool_capacity = o_.buffer_pool_capacity;
    c.rpc_timeout = o_.rpc_timeout;
    c.forward_backoff = o_.forward_backoff;
    c.heartbeat_interval = o_.heartbeat_interval;
    c.log_requests = o_.log_requests;
    s.node = std::make_unique<ClusterNode>(std::move(c), std::move(server), s.flaky_rpc);
    return s.node->Start();
  }

  Options o_;
  std::vector<std::string> ids_;
  std::map<std::string, std::string> addrs_;
  std::vector<Slot> slots_;
};

}  // namespace engine
