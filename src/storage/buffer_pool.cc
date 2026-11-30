#include "storage/buffer_pool.h"

namespace engine {

BufferPool::BufferPool(size_t capacity_entries) : capacity_(capacity_entries) {
  frames_.resize(capacity_entries);
}

bool BufferPool::Get(const std::string& block_key, std::string* out) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = index_.find(block_key);
  if (it == index_.end()) return false;
  Frame& f = frames_[it->second];
  f.referenced = true;
  *out = f.data;
  return true;
}

std::string BufferPool::Put(const std::string& block_key, std::string data) {
  std::lock_guard<std::mutex> lock(mu_);
  if (capacity_ == 0) return "";

  auto it = index_.find(block_key);
  if (it != index_.end()) {
    frames_[it->second].data = std::move(data);
    frames_[it->second].referenced = true;
    return "";
  }

  if (size_ < capacity_) {
    size_t slot = size_++;
    // Reference bit starts false: it should reflect real access (a
    // subsequent Get), not just having been loaded. Otherwise, with a pool
    // that fills up before anything is ever re-referenced, every frame
    // would start with its second chance already "used up" by nothing, and
    // eviction order would degrade to plain insertion order instead of
    // actually favoring recently-accessed blocks.
    frames_[slot] = Frame{block_key, std::move(data), false};
    index_[block_key] = slot;
    return "";
  }

  // CLOCK eviction: sweep giving each frame a second chance if its
  // reference bit is set, otherwise evict it.
  for (;;) {
    Frame& candidate = frames_[clock_hand_];
    if (candidate.referenced) {
      candidate.referenced = false;
      clock_hand_ = (clock_hand_ + 1) % capacity_;
      continue;
    }
    std::string evicted_key = candidate.key;
    index_.erase(candidate.key);
    candidate = Frame{block_key, std::move(data), true};
    index_[block_key] = clock_hand_;
    clock_hand_ = (clock_hand_ + 1) % capacity_;
    return evicted_key;
  }
}

size_t BufferPool::Size() const {
  std::lock_guard<std::mutex> lock(mu_);
  return size_;
}

}  // namespace engine
