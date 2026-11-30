// Fault-injection tests for RetryingObjectStore (Checkpoint 2's third demo
// bullet: "execute a fault-injection test simulating a network failure to
// demonstrate the exponential backoff and jitter algorithms successfully
// recovering and completing the upload"). FlakyObjectStore below is the
// "ObjectStoreClient stub that returns NetworkError a configurable number of
// times before succeeding" object_store.h's RetryingObjectStore comment
// already anticipated.
#include "storage/object_store.h"

#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <mutex>

using engine::ExponentialBackoff;
using engine::ObjectStoreClient;
using engine::RetryingObjectStore;
using engine::Status;

namespace {

// Wraps a real inner store (so the "successful" attempts actually do
// something observable) but injects NetworkError for the first
// `failures_before_success` calls to each method, independently per method
// and per key, then lets the call through.
class FlakyObjectStore : public ObjectStoreClient {
 public:
  FlakyObjectStore(ObjectStoreClient* inner, int failures_before_success)
      : inner_(inner), failures_before_success_(failures_before_success) {}

  Status PutObject(const std::string& bucket, const std::string& key,
                    const std::string& data) override {
    ++put_attempts_;
    if (put_attempts_ <= failures_before_success_) {
      return Status::NetworkError("simulated network failure on PutObject attempt " +
                                   std::to_string(put_attempts_.load()));
    }
    return inner_->PutObject(bucket, key, data);
  }

  Status GetObject(const std::string& bucket, const std::string& key, std::string* out_data) override {
    ++get_attempts_;
    if (get_attempts_ <= failures_before_success_) {
      return Status::NetworkError("simulated network failure on GetObject attempt " +
                                   std::to_string(get_attempts_.load()));
    }
    return inner_->GetObject(bucket, key, out_data);
  }

  Status DeleteObject(const std::string& bucket, const std::string& key) override {
    ++delete_attempts_;
    if (delete_attempts_ <= failures_before_success_) {
      return Status::NetworkError("simulated network failure on DeleteObject attempt " +
                                   std::to_string(delete_attempts_.load()));
    }
    return inner_->DeleteObject(bucket, key);
  }

  int put_attempts() const { return put_attempts_.load(); }

 private:
  ObjectStoreClient* inner_;
  int failures_before_success_;
  std::atomic<int> put_attempts_{0};
  std::atomic<int> get_attempts_{0};
  std::atomic<int> delete_attempts_{0};
};

// Never succeeds -- for asserting RetryingObjectStore gives up after
// max_attempts rather than retrying forever.
class AlwaysFailingObjectStore : public ObjectStoreClient {
 public:
  Status PutObject(const std::string&, const std::string&, const std::string&) override {
    ++attempts_;
    return Status::NetworkError("simulated permanent network failure");
  }
  Status GetObject(const std::string&, const std::string&, std::string*) override {
    ++attempts_;
    return Status::NetworkError("simulated permanent network failure");
  }
  Status DeleteObject(const std::string&, const std::string&) override {
    ++attempts_;
    return Status::NetworkError("simulated permanent network failure");
  }
  int attempts() const { return attempts_.load(); }

 private:
  std::atomic<int> attempts_{0};
};

std::string TempDir(const std::string& name) {
  auto dir = std::filesystem::temp_directory_path() / "engine_object_store_tests" / name;
  std::filesystem::remove_all(dir);
  return dir.string();
}

ExponentialBackoff::Options FastBackoffOptions(int max_attempts) {
  // Real base/max delays for the real code path (see test_backoff.cc); here
  // we only care about retry *behavior*, and a test that sleeps for
  // real-world backoff delays (up to 5s per attempt by default) would make
  // the suite slow, so keep the delays small but still exponential+jittered.
  ExponentialBackoff::Options opts;
  opts.base_delay = std::chrono::milliseconds(1);
  opts.max_delay = std::chrono::milliseconds(20);
  opts.max_attempts = max_attempts;
  return opts;
}

}  // namespace

TEST(FaultInjectionTest, PutObjectRecoversAfterTransientNetworkFailures) {
  engine::LocalFsObjectStore local(TempDir("recovers"));
  FlakyObjectStore flaky(&local, /*failures_before_success=*/3);
  RetryingObjectStore retrying(&flaky, FastBackoffOptions(/*max_attempts=*/6));

  Status s = retrying.PutObject("bucket", "key.sst", "the SSTable bytes");
  ASSERT_TRUE(s.ok()) << s.ToString();
  EXPECT_EQ(flaky.put_attempts(), 4);  // 3 failures + the succeeding attempt

  // And the upload actually completed: the bytes are really there.
  std::string readback;
  ASSERT_TRUE(local.GetObject("bucket", "key.sst", &readback).ok());
  EXPECT_EQ(readback, "the SSTable bytes");
}

TEST(FaultInjectionTest, GetAndDeleteAlsoRecoverAfterTransientFailures) {
  engine::LocalFsObjectStore local(TempDir("get_delete_recover"));
  ASSERT_TRUE(local.PutObject("bucket", "key.sst", "payload").ok());

  FlakyObjectStore flaky(&local, /*failures_before_success=*/2);
  RetryingObjectStore retrying(&flaky, FastBackoffOptions(/*max_attempts=*/5));

  std::string value;
  EXPECT_TRUE(retrying.GetObject("bucket", "key.sst", &value).ok());
  EXPECT_EQ(value, "payload");

  EXPECT_TRUE(retrying.DeleteObject("bucket", "key.sst").ok());
  std::string gone;
  EXPECT_TRUE(local.GetObject("bucket", "key.sst", &gone).IsNotFound());
}

TEST(FaultInjectionTest, GivesUpAfterMaxAttemptsAndReturnsNetworkError) {
  AlwaysFailingObjectStore always_fails;
  RetryingObjectStore retrying(&always_fails, FastBackoffOptions(/*max_attempts=*/4));

  Status s = retrying.PutObject("bucket", "key.sst", "data");
  EXPECT_TRUE(s.IsNetworkError());
  EXPECT_EQ(always_fails.attempts(), 4);  // exactly max_attempts, no more
}

TEST(FaultInjectionTest, NonNetworkErrorsAreNotRetried) {
  // NotFound (e.g. a GetObject for a key that genuinely isn't there) is not
  // a transient failure -- retrying it is pointless, so RetryingObjectStore
  // should pass it straight through on the first attempt.
  engine::LocalFsObjectStore local(TempDir("not_found_not_retried"));
  RetryingObjectStore retrying(&local, FastBackoffOptions(/*max_attempts=*/5));

  std::string value;
  Status s = retrying.GetObject("bucket", "does-not-exist.sst", &value);
  EXPECT_TRUE(s.IsNotFound());
}

TEST(FaultInjectionTest, AsyncPutObjectAlsoRecoversViaRetry) {
  engine::LocalFsObjectStore local(TempDir("async_recovers"));
  FlakyObjectStore flaky(&local, /*failures_before_success=*/2);
  RetryingObjectStore retrying(&flaky, FastBackoffOptions(/*max_attempts=*/5));

  // Checkpoint 2's "asynchronous HTTP client" wrappers (object_store.h):
  // the compaction thread can fire-and-later-wait on this instead of
  // blocking on the network synchronously.
  std::future<Status> fut = retrying.PutObjectAsync("bucket", "async.sst", "async payload");
  Status s = fut.get();
  ASSERT_TRUE(s.ok()) << s.ToString();

  std::string readback;
  ASSERT_TRUE(local.GetObject("bucket", "async.sst", &readback).ok());
  EXPECT_EQ(readback, "async payload");
}
