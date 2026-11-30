#include "storage/object_store.h"

#include <sys/stat.h>

#include <cstdio>
#include <cstring>
#include <fstream>
#include <sstream>
#include <thread>

#include "common/logger.h"

namespace engine {

namespace {
constexpr const char* kTag = "ObjectStore";

Status MakeDirRecursive(const std::string& path) {
  std::string partial;
  std::istringstream iss(path);
  std::string segment;
  while (std::getline(iss, segment, '/')) {
    if (segment.empty()) {
      partial += "/";
      continue;
    }
    partial += segment + "/";
    if (::mkdir(partial.c_str(), 0755) != 0 && errno != EEXIST) {
      return Status::IOError(std::string("mkdir failed for ") + partial + ": " + std::strerror(errno));
    }
  }
  return Status::OK();
}
}  // namespace

LocalFsObjectStore::LocalFsObjectStore(std::string root_dir) : root_dir_(std::move(root_dir)) {
  MakeDirRecursive(root_dir_);
}

std::string LocalFsObjectStore::PathFor(const std::string& bucket, const std::string& key) const {
  return root_dir_ + "/" + bucket + "/" + key;
}

Status LocalFsObjectStore::PutObject(const std::string& bucket, const std::string& key,
                                      const std::string& data) {
  Status s = MakeDirRecursive(root_dir_ + "/" + bucket);
  if (!s.ok()) return s;
  std::string path = PathFor(bucket, key);
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  if (!out) return Status::IOError("failed to open object for write: " + path);
  out.write(data.data(), static_cast<std::streamsize>(data.size()));
  if (!out) return Status::IOError("failed writing object: " + path);
  LOG_SUCCESS(kTag, "PUT " << bucket << "/" << key << " (" << data.size() << " bytes)");
  return Status::OK();
}

Status LocalFsObjectStore::GetObject(const std::string& bucket, const std::string& key,
                                      std::string* out_data) {
  std::string path = PathFor(bucket, key);
  std::ifstream in(path, std::ios::binary | std::ios::ate);
  if (!in) return Status::NotFound("object not found: " + bucket + "/" + key);
  std::streamsize size = in.tellg();
  in.seekg(0);
  out_data->resize(static_cast<size_t>(size));
  if (size > 0 && !in.read(out_data->data(), size)) {
    return Status::IOError("failed reading object: " + path);
  }
  return Status::OK();
}

Status LocalFsObjectStore::DeleteObject(const std::string& bucket, const std::string& key) {
  std::string path = PathFor(bucket, key);
  if (std::remove(path.c_str()) != 0 && errno != ENOENT) {
    return Status::IOError(std::string("failed deleting object: ") + std::strerror(errno));
  }
  return Status::OK();
}

// --------------------------------------------------------------------------
// RetryingObjectStore
// --------------------------------------------------------------------------

RetryingObjectStore::RetryingObjectStore(ObjectStoreClient* inner,
                                          ExponentialBackoff::Options backoff_opts)
    : inner_(inner), backoff_(backoff_opts) {}

template <typename Fn>
Status RetryingObjectStore::WithRetry(const char* op_name, Fn&& fn) {
  int attempt = 0;
  for (;;) {
    Status s = fn();
    if (s.ok() || !s.IsNetworkError()) return s;

    // HasAttemptsLeft(attempt) answers "is attempt number `attempt` (0-based)
    // still within budget" -- i.e. it's meant to be checked against the
    // *next* attempt we're about to make, not the one we just made. Checking
    // it against the current `attempt` let one extra fn() call slip through
    // (max_attempts=4 was making 5 calls total).
    if (!backoff_.HasAttemptsLeft(attempt + 1)) {
      LOG_ERROR(kTag, op_name << " giving up after " << backoff_.max_attempts()
                               << " attempts: " << s.ToString());
      return s;
    }
    auto delay = backoff_.NextDelay(attempt);
    LOG_WARN(kTag, op_name << " failed (" << s.ToString() << "), retrying in " << delay.count()
                            << "ms [attempt " << (attempt + 1) << "/" << backoff_.max_attempts()
                            << "]");
    std::this_thread::sleep_for(delay);
    ++attempt;
  }
}

Status RetryingObjectStore::PutObject(const std::string& bucket, const std::string& key,
                                       const std::string& data) {
  return WithRetry("PutObject", [&] { return inner_->PutObject(bucket, key, data); });
}

Status RetryingObjectStore::GetObject(const std::string& bucket, const std::string& key,
                                       std::string* out_data) {
  return WithRetry("GetObject", [&] { return inner_->GetObject(bucket, key, out_data); });
}

Status RetryingObjectStore::DeleteObject(const std::string& bucket, const std::string& key) {
  return WithRetry("DeleteObject", [&] { return inner_->DeleteObject(bucket, key); });
}

}  // namespace engine
