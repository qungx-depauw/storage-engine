#include "util/backoff.h"

#include <gtest/gtest.h>

using engine::ExponentialBackoff;

TEST(BackoffTest, DelayIsWithinCapAndGrowsWithAttempt) {
  ExponentialBackoff::Options opts;
  opts.base_delay = std::chrono::milliseconds(10);
  opts.max_delay = std::chrono::milliseconds(1000);
  opts.max_attempts = 10;
  ExponentialBackoff backoff(opts);
  backoff.SeedForTest(42);

  for (int attempt = 0; attempt < opts.max_attempts; ++attempt) {
    auto delay = backoff.NextDelay(attempt);
    EXPECT_GE(delay.count(), 0);
    EXPECT_LE(delay.count(), opts.max_delay.count());
  }
}

TEST(BackoffTest, RespectsMaxDelayCapEvenAtHighAttempts) {
  ExponentialBackoff::Options opts;
  opts.base_delay = std::chrono::milliseconds(50);
  opts.max_delay = std::chrono::milliseconds(500);
  opts.max_attempts = 20;
  ExponentialBackoff backoff(opts);
  backoff.SeedForTest(7);

  for (int attempt = 0; attempt < 20; ++attempt) {
    auto delay = backoff.NextDelay(attempt);
    EXPECT_LE(delay.count(), opts.max_delay.count());
  }
}

TEST(BackoffTest, HasAttemptsLeftRespectsMaxAttempts) {
  ExponentialBackoff::Options opts;
  opts.max_attempts = 3;
  ExponentialBackoff backoff(opts);
  EXPECT_TRUE(backoff.HasAttemptsLeft(0));
  EXPECT_TRUE(backoff.HasAttemptsLeft(2));
  EXPECT_FALSE(backoff.HasAttemptsLeft(3));
}
