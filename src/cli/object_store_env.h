#pragma once

#include <cstdlib>
#include <memory>
#include <string>

#include "common/logger.h"
#include "storage/minio_object_store.h"
#include "storage/object_store.h"

namespace engine {

// Builds the object store a CLI process should flush SSTables to, from the same
// ENGINE_* environment variables engine_cli uses (Checkpoint 2):
//
//   default            local-disk store under <data_dir>/objectstore, so the demo
//                      runs offline with no Docker
//   ENGINE_USE_MINIO=1 a real MinIO / RustFS endpoint (ENGINE_MINIO_HOST /
//                      _PORT / _ACCESS_KEY / _SECRET_KEY override the defaults
//                      docker/docker-compose.yml uses)
//
// Either way it is wrapped in RetryingObjectStore, so uploads always go through
// the exponential-backoff-and-jitter path. In a cluster every node points at
// the same bucket and tags its objects "<node_id>-<file>", so the MinIO console
// shows each node's SSTables landing side by side.
struct ObjectStoreSetup {
  std::unique_ptr<ObjectStoreClient> backing;
  std::unique_ptr<ObjectStoreClient> retrying;  // what DBOptions::object_store should point at
  bool use_minio = false;
};

inline std::string EnvOrDefault(const char* name, const std::string& fallback) {
  const char* v = std::getenv(name);
  return (v && *v) ? std::string(v) : fallback;
}

inline ObjectStoreSetup MakeObjectStoreFromEnv(const std::string& data_dir, const std::string& bucket,
                                               const char* log_tag) {
  ObjectStoreSetup setup;
  setup.use_minio = EnvOrDefault("ENGINE_USE_MINIO", "") == "1";
  if (setup.use_minio) {
    MinioOptions o;
    o.host = EnvOrDefault("ENGINE_MINIO_HOST", o.host);
    o.port = static_cast<uint16_t>(std::stoi(EnvOrDefault("ENGINE_MINIO_PORT", std::to_string(o.port))));
    o.access_key = EnvOrDefault("ENGINE_MINIO_ACCESS_KEY", o.access_key);
    o.secret_key = EnvOrDefault("ENGINE_MINIO_SECRET_KEY", o.secret_key);
    auto minio = std::make_unique<MinioObjectStore>(o);
    LOG_INFO(log_tag, "using MinIO/S3 object store at " << o.host << ":" << o.port);
    Status s = minio->EnsureBucket(bucket);  // idempotent, so safe from every node at startup
    if (s.ok()) {
      LOG_SUCCESS(log_tag, "bucket '" << bucket << "' ready");
    } else {
      LOG_ERROR(log_tag, "could not ensure bucket '" << bucket << "' exists: " << s.ToString()
                                                      << " -- SSTable uploads will fail until this is fixed "
                                                         "(is `docker compose up -d` running?)");
    }
    setup.backing = std::move(minio);
  } else {
    setup.backing = std::make_unique<LocalFsObjectStore>(data_dir + "/objectstore");
    LOG_INFO(log_tag, "using local-disk object store at " << data_dir << "/objectstore"
                                                           << " (set ENGINE_USE_MINIO=1 for real MinIO)");
  }
  setup.retrying = std::make_unique<RetryingObjectStore>(setup.backing.get());
  return setup;
}

}  // namespace engine
