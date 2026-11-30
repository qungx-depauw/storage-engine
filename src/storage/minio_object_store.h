#pragma once

#include <cstdint>
#include <string>

#include "common/status.h"
#include "net/http_client.h"
#include "storage/object_store.h"

namespace engine {

struct MinioOptions {
  std::string host = "localhost";
  uint16_t port = 9000;
  std::string access_key = "engine-admin";
  std::string secret_key = "engine-secret-key";
  std::string region = "us-east-1";
};

// Real S3-compatible HTTP client for MinIO, satisfying object_store.h's
// Checkpoint-2 TODO. docker/docker-compose.yml stands up a matching MinIO
// instance at http://localhost:9000 with the same default credentials.
//
// What's "custom" about it: no AWS SDK, no libcurl -- requests go out over
// HttpClient (src/net/http_client.h), a small hand-rolled HTTP/1.1-over-TCP
// client, and every request is signed by hand following the AWS Signature
// Version 4 algorithm (canonical request -> string to sign -> derived
// signing key -> Authorization header), using the real SHA-256 hash of the
// request body rather than the "UNSIGNED-PAYLOAD" shortcut.
//
// RetryingObjectStore (object_store.h) still wraps this exactly as it wraps
// LocalFsObjectStore -- this class only has to return Status::NetworkError()
// for the failures retrying should cover (connection refused, timeout,
// malformed response, 5xx) and non-network Statuses (NotFound, etc.) for
// everything else, which is what HttpClient's contract above gives it.
//
// ObjectStoreClient::PutObjectAsync/GetObjectAsync/DeleteObjectAsync (the
// default implementations in object_store.h) make this usable
// asynchronously -- the "asynchronous HTTP client" the proposal asks for --
// without this class needing its own thread pool.
class MinioObjectStore : public ObjectStoreClient {
 public:
  explicit MinioObjectStore(MinioOptions options = {});

  Status PutObject(const std::string& bucket, const std::string& key,
                    const std::string& data) override;
  Status GetObject(const std::string& bucket, const std::string& key,
                    std::string* out_data) override;
  Status DeleteObject(const std::string& bucket, const std::string& key) override;

  // Creates `bucket` if it doesn't already exist. Idempotent: MinIO returns
  // 409 BucketAlreadyOwnedByYou if it's already there, which this treats as
  // success. Not part of the ObjectStoreClient interface -- call it once
  // (e.g. from DB::Open, or a CLI setup step) against a fresh MinIO.
  Status EnsureBucket(const std::string& bucket);

  const MinioOptions& options() const { return options_; }

 private:
  Status DoRequest(const std::string& method, const std::string& bucket, const std::string& key,
                    const std::string& body, HttpResponse* out_resp);

  MinioOptions options_;
};

}  // namespace engine
