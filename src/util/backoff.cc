#include "util/backoff.h"

#include <algorithm>
#include <thread>

namespace engine {

ExponentialBackoff::ExponentialBackoff() : ExponentialBackoff(Options()) {}

ExponentialBackoff::ExponentialBackoff(Options opts)
    : opts_(opts), rng_(std::random_device{}()) {}

std::chrono::milliseconds ExponentialBackoff::NextDelay(int attempt) {
  using namespace std::chrono;
  if (attempt < 0) attempt = 0;
  // Cap the shift so 2^attempt can't overflow for pathological attempt counts.
  int shift = std::min(attempt, 30);
  int64_t exp_ms = static_cast<int64_t>(opts_.base_delay.count()) * (int64_t{1} << shift);
  int64_t capped_ms = std::min<int64_t>(exp_ms, opts_.max_delay.count());
  if (capped_ms <= 0) return milliseconds(0);
  std::uniform_int_distribution<int64_t> dist(0, capped_ms);
  return milliseconds(dist(rng_));
}

void ExponentialBackoff::Sleep(int attempt) {
  std::this_thread::sleep_for(NextDelay(attempt));
}

}  // namespace engine
