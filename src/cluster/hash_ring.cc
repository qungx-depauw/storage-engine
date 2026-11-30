#include "cluster/hash_ring.h"

#include <algorithm>
#include <functional>

namespace engine {

ConsistentHashRing::ConsistentHashRing(int virtual_nodes_per_node)
    : virtual_nodes_per_node_(virtual_nodes_per_node) {}

uint64_t ConsistentHashRing::HashString(const std::string& s) {
  // FNV-1a (64-bit) over the key bytes...
  uint64_t h = 14695981039346656037ULL;
  for (unsigned char c : s) {
    h ^= c;
    h *= 1099511628211ULL;
  }
  // ...then the splitmix64 finaliser. FNV-1a alone barely changes the high
  // bits for near-identical strings like "n1#0", "n1#1", ... which would
  // clump a node's virtual nodes together on the ring; the finaliser
  // avalanches every input bit across all 64 output bits.
  h ^= h >> 30;
  h *= 0xbf58476d1ce4e5b9ULL;
  h ^= h >> 27;
  h *= 0x94d049bb133111ebULL;
  h ^= h >> 31;
  return h;
}

void ConsistentHashRing::AddNode(const std::string& node_id) {
  if (std::find(nodes_.begin(), nodes_.end(), node_id) != nodes_.end()) return;
  nodes_.push_back(node_id);
  for (int i = 0; i < virtual_nodes_per_node_; ++i) {
    std::string vnode_key = node_id + "#" + std::to_string(i);
    ring_[HashString(vnode_key)] = node_id;
  }
}

void ConsistentHashRing::RemoveNode(const std::string& node_id) {
  nodes_.erase(std::remove(nodes_.begin(), nodes_.end(), node_id), nodes_.end());
  for (int i = 0; i < virtual_nodes_per_node_; ++i) {
    std::string vnode_key = node_id + "#" + std::to_string(i);
    ring_.erase(HashString(vnode_key));
  }
}

std::string ConsistentHashRing::Route(const std::string& key) const {
  if (ring_.empty()) return "";
  uint64_t h = HashString(key);
  auto it = ring_.lower_bound(h);
  if (it == ring_.end()) it = ring_.begin();  // wrap around the ring
  return it->second;
}

}  // namespace engine
