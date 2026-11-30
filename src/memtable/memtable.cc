#include "memtable/memtable.h"

namespace engine {

void MemTable::Put(const std::string& key, const std::string& value, uint64_t seq) {
  size_t added = key.size() + value.size();
  bool inserted = list_.Insert(key, MemValue{value, false}, seq);
  if (inserted) {
    approx_bytes_.fetch_add(added, std::memory_order_relaxed);
  }
}

void MemTable::Delete(const std::string& key, uint64_t seq) {
  bool inserted = list_.Insert(key, MemValue{"", true}, seq);
  if (inserted) {
    approx_bytes_.fetch_add(key.size(), std::memory_order_relaxed);
  }
}

bool MemTable::Get(const std::string& key, std::string* out_value, bool* out_tombstone) const {
  LockFreeSkipList<MemValue>::Entry entry;
  if (!list_.Get(key, &entry)) return false;
  *out_value = entry.value.data;
  *out_tombstone = entry.value.tombstone;
  return true;
}

}  // namespace engine
