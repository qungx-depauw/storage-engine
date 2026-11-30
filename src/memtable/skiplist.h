#pragma once

// A lock-free, concurrent skip list keyed by std::string, used as the
// engine's MemTable. Multiple threads may call Insert()/Get() concurrently
// without ever taking a mutex.
//
// Design notes (why this is safe without locks):
//
//  * Every key maps to exactly one Node. A Node is created at most once per
//    key: concurrent inserts of a *new* key race to link a Node into the
//    list via compare_exchange on `next` pointers (classic lock-free
//    skip-list insertion, e.g. Fraser 2004 / java.util.concurrent's
//    ConcurrentSkipListMap, simplified because this MemTable never
//    physically deletes a node — a DELETE is just a tombstone value).
//  * A repeat PUT/DELETE for an *existing* key never touches `next`
//    pointers at all: it swaps the Node's `value` pointer with a CAS loop
//    keyed on a monotonically increasing sequence number, so even racing
//    writers converge on "highest sequence number wins" instead of
//    corrupting the list or losing an update.
//  * Readers (Get) only ever follow `next` pointers with memory_order_acquire
//    loads and read `value` with acquire, matching the release stores done
//    by writers, so a reader can never observe a partially-linked node or a
//    torn value pointer.
//  * Because nodes are never unlinked or freed while the list is live, a
//    reader can safely dereference any Node it observes without a hazard
//    pointer/epoch scheme. Nodes are only freed in ~SkipList() once no
//    concurrent access is possible.

#include <atomic>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

namespace engine {

template <typename Value>
class LockFreeSkipList {
 public:
  static constexpr int kMaxHeight = 12;

  struct Entry {
    std::string key;
    Value value;
    uint64_t seq;
  };

  LockFreeSkipList() { head_ = NewNode("", Value{}, 0, kMaxHeight); }

  ~LockFreeSkipList() {
    Node* n = head_;
    while (n) {
      Node* next = n->next[0].load(std::memory_order_relaxed);
      delete n;
      n = next;
    }
  }

  LockFreeSkipList(const LockFreeSkipList&) = delete;
  LockFreeSkipList& operator=(const LockFreeSkipList&) = delete;

  // Inserts `value` for `key` at sequence number `seq`, or, if `key`
  // already exists, replaces its value iff `seq` is greater than the
  // currently stored sequence number (last-writer-wins under concurrent
  // racing writers). Returns true if this call's value ended up stored.
  bool Insert(const std::string& key, Value value, uint64_t seq) {
    Node* preds[kMaxHeight];
    Node* succs[kMaxHeight];

    for (;;) {
      Node* found = FindNode(key, preds, succs);
      if (found != nullptr) {
        return TryReplaceValue(found, std::move(value), seq);
      }

      int height = RandomHeight();
      Node* new_node = NewNode(key, value, seq, height);
      for (int level = 0; level < height; ++level) {
        new_node->next[level].store(succs[level], std::memory_order_relaxed);
      }

      // Link at level 0 first; this is the linearization point that makes
      // the node visible to readers walking the bottom list.
      if (!preds[0]->next[0].compare_exchange_strong(succs[0], new_node,
                                                       std::memory_order_release,
                                                       std::memory_order_relaxed)) {
        delete new_node;
        continue;  // Lost the race for this key; retry the whole search.
      }

      // Link remaining levels best-effort; if a CAS at a higher level loses
      // a race, re-search at just that level and retry. Failing to fully
      // link higher levels only costs search efficiency, never correctness,
      // since level 0 already has the authoritative chain.
      for (int level = 1; level < height; ++level) {
        for (;;) {
          Node* p = preds[level];
          Node* s = succs[level];
          new_node->next[level].store(s, std::memory_order_relaxed);
          if (p->next[level].compare_exchange_strong(s, new_node, std::memory_order_release,
                                                       std::memory_order_relaxed)) {
            break;
          }
          // Re-find preds/succs at this level after losing the race.
          FindNode(key, preds, succs);
          if (preds[level] == nullptr) break;  // Shouldn't happen; defensive.
        }
      }
      return true;
    }
  }

  // Looks up `key`. Returns true and fills `out` if found (including
  // tombstones — callers decide how to interpret Value).
  bool Get(const std::string& key, Entry* out) const {
    Node* preds[kMaxHeight];
    Node* succs[kMaxHeight];
    Node* found = const_cast<LockFreeSkipList*>(this)->FindNode(key, preds, succs);
    if (!found) return false;
    out->key = found->key;
    out->value = found->value.load(std::memory_order_acquire)->data;
    out->seq = found->value.load(std::memory_order_acquire)->seq;
    return true;
  }

  // Approximate size (number of distinct keys). Not synchronized against
  // concurrent inserts beyond what the underlying atomics guarantee, which
  // is fine for a size-threshold heuristic that triggers compaction.
  size_t ApproxSize() const {
    size_t count = 0;
    Node* n = head_->next[0].load(std::memory_order_acquire);
    while (n) {
      ++count;
      n = n->next[0].load(std::memory_order_acquire);
    }
    return count;
  }

  // Ordered forward iteration over the bottom level, used by compaction to
  // serialize the MemTable into an immutable SSTable. Safe to call
  // concurrently with Insert() (may or may not see very recent inserts,
  // which is fine since the caller should have already swapped this table
  // out of the write path before compacting it).
  template <typename Fn>
  void ForEach(Fn&& fn) const {
    Node* n = head_->next[0].load(std::memory_order_acquire);
    while (n) {
      auto* v = n->value.load(std::memory_order_acquire);
      fn(n->key, v->data, v->seq);
      n = n->next[0].load(std::memory_order_acquire);
    }
  }

 private:
  struct ValueBox {
    Value data;
    uint64_t seq;
  };

  struct Node {
    std::string key;
    std::atomic<ValueBox*> value;
    int height;
    std::vector<std::atomic<Node*>> next;

    Node(std::string k, int h) : key(std::move(k)), value(nullptr), height(h), next(h) {}
    ~Node() { delete value.load(std::memory_order_relaxed); }
  };

  Node* NewNode(const std::string& key, Value value, uint64_t seq, int height) {
    Node* n = new Node(key, height);
    n->value.store(new ValueBox{std::move(value), seq}, std::memory_order_relaxed);
    return n;
  }

  bool TryReplaceValue(Node* node, Value value, uint64_t seq) {
    ValueBox* new_box = new ValueBox{std::move(value), seq};
    for (;;) {
      ValueBox* old_box = node->value.load(std::memory_order_acquire);
      if (old_box != nullptr && old_box->seq >= seq) {
        // A newer (or equal, first-writer-wins for ties) write already won.
        delete new_box;
        return false;
      }
      if (node->value.compare_exchange_weak(old_box, new_box, std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
        // NB: intentionally leaking `old_box` rather than freeing it here.
        // A concurrent reader may still hold a raw ValueBox* it loaded
        // before this CAS; without a hazard-pointer/epoch reclamation
        // scheme, freeing it here would be a use-after-free. This trades
        // memory for a lock-free, wait-free-on-the-read-path design, which
        // is the standard trade-off for this class of data structure and
        // acceptable for a MemTable that gets swapped out and destroyed
        // wholesale once it is flushed to an SSTable (Checkpoint 2).
        return true;
      }
    }
  }

  // Finds `key`, filling `preds`/`succs` with the predecessor/successor at
  // every level (needed for insertion). Returns the Node* if key is present
  // at level 0, else nullptr.
  Node* FindNode(const std::string& key, Node** preds, Node** succs) {
    Node* pred = head_;
    Node* found = nullptr;
    for (int level = kMaxHeight - 1; level >= 0; --level) {
      Node* curr = pred->next[level].load(std::memory_order_acquire);
      while (curr != nullptr && curr->key < key) {
        pred = curr;
        curr = pred->next[level].load(std::memory_order_acquire);
      }
      preds[level] = pred;
      succs[level] = curr;
      if (found == nullptr && curr != nullptr && curr->key == key) {
        found = curr;
      }
    }
    return found;
  }

  static int RandomHeight() {
    // Geometric distribution: level i has probability 1/2^i, capped at
    // kMaxHeight, giving expected O(log n) search/insert. Each thread gets
    // its own thread_local generator so concurrent inserts never share
    // mutable RNG state (a real data race otherwise, since std::mt19937 is
    // not itself synchronized).
    thread_local std::mt19937 rng{std::random_device{}()};
    int height = 1;
    std::uniform_int_distribution<int> coin(0, 1);
    while (height < kMaxHeight && coin(rng) == 0) {
      ++height;
    }
    return height;
  }

  Node* head_;
};

}  // namespace engine
