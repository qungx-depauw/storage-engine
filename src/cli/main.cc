// Command-line REPL for the storage engine (the project's "user interface"
// per the proposal: no GUI, just a CLI + developer API). Supports:
//   PUT <key> <value...>
//   GET <key>
//   DELETE <key>
//   FLUSH          -- Checkpoint 2: force the background compaction thread
//                      to serialize the MemTable into an SSTable right now
//                      (and upload it, if an object store is configured)
//                      instead of waiting to cross the flush threshold.
//   GET <key>      -- Checkpoint 1-2: MemTable only. Checkpoint 3: falls
//                      through the Buffer Pool Manager to SSTables/the
//                      object store on a MemTable miss, so a key that's
//                      already been FLUSHed is still readable -- watch the
//                      log lines for cache HIT/MISS and, on a miss, which
//                      backing store served it.
//   STATUS         -- memtable size/key count, SSTables flushed, and
//                      (Checkpoint 3) Buffer Pool size/capacity + cache
//                      hit/miss counts.
//   HELP
//   EXIT / QUIT
//
// Object store wiring (Checkpoint 2): by default the CLI flushes to local
// disk only (LocalFsObjectStore under <data_dir>/objectstore), wrapped in
// RetryingObjectStore so the demo still exercises real backoff+jitter retry
// logic even offline. Set ENGINE_USE_MINIO=1 to flush to a real MinIO
// instead (see docker/docker-compose.yml for the matching endpoint); host/
// port/credentials can be overridden via ENGINE_MINIO_HOST, ENGINE_MINIO_
// PORT, ENGINE_MINIO_ACCESS_KEY, ENGINE_MINIO_SECRET_KEY.
//
// Buffer Pool wiring (Checkpoint 3): capacity defaults to a demo-friendly
// 3 SSTable-sized blocks so a handful of FLUSH/GET cycles is enough to
// force a real CLOCK eviction on camera; override with
// ENGINE_BUFFER_POOL_CAPACITY.
#include <cstdlib>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "common/logger.h"
#include "db/db.h"
#include "storage/minio_object_store.h"
#include "storage/object_store.h"

namespace {

constexpr const char* kTag = "CLI";

std::vector<std::string> Tokenize(const std::string& line) {
  std::istringstream iss(line);
  std::vector<std::string> tokens;
  std::string tok;
  while (iss >> tok) tokens.push_back(tok);
  return tokens;
}

void PrintBanner() {
  std::cout << "Decoupled Cloud-Native Storage Engine -- Checkpoint 3 CLI\n"
            << "Commands: PUT <key> <value...> | GET <key> | DELETE <key> | FLUSH | STATUS | HELP | EXIT\n";
}

std::string EnvOr(const char* name, const std::string& fallback) {
  const char* v = std::getenv(name);
  return (v && *v) ? std::string(v) : fallback;
}

}  // namespace

int main(int argc, char** argv) {
  engine::DBOptions options;
  options.data_dir = (argc > 1) ? argv[1] : "./data";
  // Checkpoint 3: small by default so FLUSHing 3-4 distinct keys and GETting
  // them back is enough to force a real CLOCK eviction live in the demo.
  options.buffer_pool_capacity =
      static_cast<size_t>(std::stoul(EnvOr("ENGINE_BUFFER_POOL_CAPACITY", "3")));

  // Checkpoint 2 object store: LocalFsObjectStore by default (works offline,
  // no Docker required), or a real MinioObjectStore when ENGINE_USE_MINIO=1
  // is set. Either way it's wrapped in RetryingObjectStore, so PUTs always
  // go through the same exponential-backoff-and-jitter path the fault-
  // injection tests exercise.
  std::unique_ptr<engine::ObjectStoreClient> backing_store;
  std::unique_ptr<engine::ObjectStoreClient> object_store;
  bool use_minio = EnvOr("ENGINE_USE_MINIO", "") == "1";
  if (use_minio) {
    engine::MinioOptions minio_opts;
    minio_opts.host = EnvOr("ENGINE_MINIO_HOST", minio_opts.host);
    minio_opts.port = static_cast<uint16_t>(std::stoi(EnvOr("ENGINE_MINIO_PORT", std::to_string(minio_opts.port))));
    minio_opts.access_key = EnvOr("ENGINE_MINIO_ACCESS_KEY", minio_opts.access_key);
    minio_opts.secret_key = EnvOr("ENGINE_MINIO_SECRET_KEY", minio_opts.secret_key);
    auto minio = std::make_unique<engine::MinioObjectStore>(minio_opts);
    LOG_INFO(kTag, "using MinIO/S3 object store at " << minio_opts.host << ":" << minio_opts.port);
    // The bucket has to exist before PutObject can write into it -- a fresh
    // container has no buckets yet. EnsureBucket is idempotent (treats
    // "already exists" as success), so it's safe to call unconditionally
    // every startup rather than only on first run.
    engine::Status bucket_status = minio->EnsureBucket(options.object_store_bucket);
    if (bucket_status.ok()) {
      LOG_SUCCESS(kTag, "bucket '" << options.object_store_bucket << "' ready");
    } else {
      LOG_ERROR(kTag, "could not ensure bucket '" << options.object_store_bucket
                                                    << "' exists: " << bucket_status.ToString()
                                                    << " -- FLUSH uploads will likely fail until this is fixed");
    }
    backing_store = std::move(minio);
  } else {
    auto local = std::make_unique<engine::LocalFsObjectStore>(options.data_dir + "/objectstore");
    LOG_INFO(kTag, "using local-disk object store at " << options.data_dir << "/objectstore"
                                                         << " (set ENGINE_USE_MINIO=1 for real MinIO)");
    backing_store = std::move(local);
  }
  object_store = std::make_unique<engine::RetryingObjectStore>(backing_store.get());
  options.object_store = object_store.get();

  engine::DB db;
  engine::Status s = db.Open(options);
  if (!s.ok()) {
    std::cerr << "Failed to open DB: " << s.ToString() << "\n";
    return 1;
  }

  PrintBanner();
  std::string line;
  std::cout << "> " << std::flush;
  while (std::getline(std::cin, line)) {
    auto tokens = Tokenize(line);
    if (tokens.empty()) {
      std::cout << "> " << std::flush;
      continue;
    }
    std::string cmd = tokens[0];
    for (auto& c : cmd) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));

    if (cmd == "EXIT" || cmd == "QUIT") {
      break;
    } else if (cmd == "HELP") {
      PrintBanner();
    } else if (cmd == "PUT") {
      if (tokens.size() < 3) {
        std::cout << "usage: PUT <key> <value...>\n";
      } else {
        std::string key = tokens[1];
        std::string value = line.substr(line.find(tokens[2]));
        engine::Status ps = db.Put(key, value);
        std::cout << (ps.ok() ? "OK" : ps.ToString()) << "\n";
      }
    } else if (cmd == "GET") {
      if (tokens.size() != 2) {
        std::cout << "usage: GET <key>\n";
      } else {
        std::string value;
        engine::Status gs = db.Get(tokens[1], &value);
        if (gs.ok()) {
          std::cout << value << "\n";
        } else if (gs.IsNotFound()) {
          std::cout << "(not found)\n";
        } else {
          std::cout << gs.ToString() << "\n";
        }
      }
    } else if (cmd == "DELETE" || cmd == "DEL") {
      if (tokens.size() != 2) {
        std::cout << "usage: DELETE <key>\n";
      } else {
        engine::Status ds = db.Delete(tokens[1]);
        std::cout << (ds.ok() ? "OK" : ds.ToString()) << "\n";
      }
    } else if (cmd == "FLUSH") {
      engine::Status fs = db.ForceFlush();
      if (fs.ok()) {
        std::cout << "OK (" << db.SSTableCount() << " SSTable(s) flushed so far)\n";
      } else {
        std::cout << fs.ToString() << "\n";
      }
    } else if (cmd == "STATUS") {
      std::cout << "memtable: " << db.ApproxMemTableKeys() << " key(s), "
                << db.ApproxMemTableBytes() << " bytes (flush threshold "
                << engine::MemTable::kDefaultFlushThresholdBytes << " bytes)\n"
                << "sstables: " << db.SSTableCount() << " flushed"
                << (use_minio ? " (uploaded to MinIO)" : " (local disk only; set ENGINE_USE_MINIO=1 for MinIO)")
                << "\n"
                << "buffer pool: " << db.BufferPoolSize() << "/" << db.BufferPoolCapacity()
                << " block(s) cached, " << db.CacheHits() << " hit(s), " << db.CacheMisses()
                << " miss(es)\n";
    } else {
      std::cout << "unknown command '" << tokens[0] << "', try HELP\n";
    }
    std::cout << "> " << std::flush;
  }

  db.Close();
  std::cout << "\nbye\n";
  return 0;
}
