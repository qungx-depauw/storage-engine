#pragma once

#include <cstdint>
#include <future>
#include <string>

#include "common/status.h"
#include "util/backoff.h"

namespace engine {

// Interface the compaction/flush path (Checkpoint 2) and the read path
// (Checkpoint 3) use to move SSTables to/from cloud object storage. Kept as
// an abstract interface so the engine core and its tests never depend on
// having a real MinIO/S3 endpoint available.
class ObjectStoreClient {
 public:
  virtual ~ObjectStoreClient() = default;

  virtual Status PutObject(const std::string& bucket, const std::string& key,
                            const std::string& data) = 0;
  virtual Status GetObject(const std::string& bucket, const std::string& key,
                            std::string* out_data) = 0;
  virtual Status DeleteObject(const std::string& bucket, const std::string& key) = 0;

  // Asynchronous convenience wrappers (Checkpoint 2): dispatch the
  // synchronous call onto a background thread via std::async and hand back
  // a future, so a caller flushing a large SSTable (the compaction thread)
  // isn't blocked for the duration of the network round-trip. Every
  // ObjectStoreClient -- LocalFsObjectStore, RetryingObjectStore, and the
  // real MinioObjectStore -- gets these for free; only PutObject/GetObject/
  // DeleteObject need overriding to actually talk to the network.
  std::future<Status> PutObjectAsync(const std::string& bucket, const std::string& key,
                                      std::string data) {
    return std::async(std::launch::async,
                       [this, bucket, key, data = std::move(data)] { return PutObject(bucket, key, data); });
  }
  std::future<Status> GetObjectAsync(const std::string& bucket, const std::string& key,
                                      std::string* out_data) {
    return std::async(std::launch::async, [this, bucket, key, out_data] { return GetObject(bucket, key, out_data); });
  }
  std::future<Status> DeleteObjectAsync(const std::string& bucket, const std::string& key) {
    return std::async(std::launch::async, [this, bucket, key] { return DeleteObject(bucket, key); });
  }
};

// Working implementation backed by the local filesystem (a directory tree
// standing in for "bucket/key"). This is genuinely functional today and is
// what the demo can fall back to if MinIO/network isn't available; it's
// also what unit tests use so they don't require Docker/MinIO to run.
class LocalFsObjectStore : public ObjectStoreClient {
 public:
  explicit LocalFsObjectStore(std::string root_dir);

  Status PutObject(const std::string& bucket, const std::string& key,
                    const std::string& data) override;
  Status GetObject(const std::string& bucket, const std::string& key,
                    std::string* out_data) override;
  Status DeleteObject(const std::string& bucket, const std::string& key) override;

 private:
  std::string PathFor(const std::string& bucket, const std::string& key) const;
  std::string root_dir_;
};

// Retry wrapper: decorates any ObjectStoreClient with exponential backoff +
// jitter (see util/backoff.h) so a real S3-compatible client (MinIO) that
// gets throttled during a large SSTable flush retries gracefully instead of
// failing the flush outright. Checkpoint 2's fault-injection tests are
// expected to exercise this against an ObjectStoreClient stub that returns
// NetworkError a configurable number of times before succeeding.
class RetryingObjectStore : public ObjectStoreClient {
 public:
  RetryingObjectStore(ObjectStoreClient* inner, ExponentialBackoff::Options backoff_opts = {});

  Status PutObject(const std::string& bucket, const std::string& key,
                    const std::string& data) override;
  Status GetObject(const std::string& bucket, const std::string& key,
                    std::string* out_data) override;
  Status DeleteObject(const std::string& bucket, const std::string& key) override;

 private:
  template <typename Fn>
  Status WithRetry(const char* op_name, Fn&& fn);

  ObjectStoreClient* inner_;
  ExponentialBackoff backoff_;
};

// The real S3-compatible client is storage/minio_object_store.h's
// MinioObjectStore, speaking HTTP + AWS Signature V4 to the MinIO endpoint
// docker/docker-compose.yml stands up. It implements this same
// ObjectStoreClient interface, so it wires up exactly like LocalFsObjectStore
// did:
//   MinioObjectStore minio({.host = "localhost", .port = 9000, ...});
//   RetryingObjectStore retrying(&minio);
// -- no changes needed to the compaction thread or any future read-path
// caller, which is the whole point of keeping this interface stable.

}  // namespace engine
