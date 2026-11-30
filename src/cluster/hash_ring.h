#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace engine {

// Consistent hash ring for cluster partition routing (Checkpoint 4).
//
// Every physical node is placed on a 64-bit ring many times ("virtual
// nodes", 150 by default) so keys spread evenly; a key belongs to the first
// virtual node clockwise from the key's own hash. The property the proposal
// asks for -- "adding or removing a node requires minimal data movement" --
// falls out of that: adding a 4th node to a 3-node ring only takes over the
// ring segments its own virtual nodes land in (~1/4 of the keys), and every
// key that moves moves TO the new node, never between the old ones. The
// tests in tests/test_hash_ring.cc assert exactly that.
//
// The hash is a fixed, portable function (FNV-1a + a splitmix64 finaliser),
// NOT std::hash: std::hash<std::string> is implementation-defined, so the
// same key would route to different nodes on Linux (libstdc++) and macOS
// (libc++), and the key->node examples in the demo script would not
// reproduce across machines. Routing must be identical on every node and
// every client anyway, so it has to be a pure function of the key bytes.
//
// The ring is built once from the static member list and then only read, so
// Route() is safe to call from many threads at once.
class ConsistentHashRing {
 public:
  explicit ConsistentHashRing(int virtual_nodes_per_node = 150);

  void AddNode(const std::string& node_id);
  void RemoveNode(const std::string& node_id);

  // Returns the node_id owning `key`, or empty string if the ring has no
  // nodes.
  std::string Route(const std::string& key) const;

  size_t NodeCount() const { return nodes_.size(); }
  const std::vector<std::string>& Nodes() const { return nodes_; }
  int virtual_nodes_per_node() const { return virtual_nodes_per_node_; }

  // The ring position (0 .. 2^64-1) a key hashes to. Public so the CLI can
  // show *why* a key landed on a given node, not just where.
  static uint64_t HashKey(const std::string& key) { return HashString(key); }

 private:
  static uint64_t HashString(const std::string& s);

  int virtual_nodes_per_node_;
  std::map<uint64_t, std::string> ring_;  // hash -> node_id
  std::vector<std::string> nodes_;
};

}  // namespace engine
