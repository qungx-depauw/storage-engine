#pragma once

#include <chrono>
#include <cstdint>
#include <random>

namespace engine {

// Exponential backoff with full jitter (AWS-style: sleep = uniform(0, min(cap,
// base * 2^attempt))). Used by the async HTTP client (Checkpoint 2) so a
// throttled MinIO/S3 flush retries gracefully instead of hammering the
// network or crashing. Implemented and unit-tested now since it has no
// dependency on the object-store client itself.
class ExponentialBackoff {
 public:
  struct Options {
    std::chrono::milliseconds base_delay{50};
    std::chrono::milliseconds max_delay{5000};
    int max_attempts = 6;
  };

  ExponentialBackoff();
  explicit ExponentialBackoff(Options opts);

  // Returns the jittered delay for the given zero-based attempt number
  // without sleeping (kept side-effect-free so it's deterministically
  // testable with a seeded RNG).
  std::chrono::milliseconds NextDelay(int attempt);

  // Convenience helper that actually sleeps the calling thread.
  void Sleep(int attempt);

  bool HasAttemptsLeft(int attempt) const { return attempt < opts_.max_attempts; }
  int max_attempts() const { return opts_.max_attempts; }

  // For tests: inject a deterministic seed.
  void SeedForTest(uint64_t seed) { rng_.seed(seed); }

 private:
  Options opts_;
  std::mt19937_64 rng_;
};

}  // namespace engine
