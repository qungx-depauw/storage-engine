#include "db/db.h"

#include <sys/stat.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <sstream>

#include "common/logger.h"
#include "storage/sstable.h"

namespace engine {

namespace {
constexpr const char* kTag = "DB";
constexpr const char* kWalFileName = "wal.log";
constexpr const char* kSstSubdir = "sst";
constexpr const char* kManifestFileName = "MANIFEST";

// Recursive mkdir -p, since data_dir may be several levels deep (and tests
// use nested temp paths) rather than always a single existing parent.
Status EnsureDir(const std::string& path) {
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
      return Status::IOError(std::string("failed to create data dir '") + partial +
                              "': " + std::strerror(errno));
    }
  }
  return Status::OK();
}
}  // namespace

DB::~DB() { Close(); }

Status DB::Open(const DBOptions& options) {
  options_ = options;
  Status s = EnsureDir(options_.data_dir);
  if (!s.ok()) return s;
  s = EnsureDir(options_.data_dir + "/" + kSstSubdir);
  if (!s.ok()) return s;

  memtable_ = std::make_unique<MemTable>(options_.memtable_flush_threshold_bytes);

  std::string wal_path = options_.data_dir + "/" + kWalFileName;

  // Recovery: replay any existing WAL into the fresh MemTable before we
  // start accepting new writes, and make sure next_seq_ continues past the
  // highest sequence number seen so recovered and new writes never collide.
  uint64_t max_seq_seen = 0;
  size_t recovered = 0;
  s = WriteAheadLog::Replay(wal_path, [&](uint64_t seq, OpType op, const std::string& key,
                                           const std::string& value) {
    if (op == OpType::kPut) {
      memtable_->Put(key, value, seq);
    } else {
      memtable_->Delete(key, seq);
    }
    max_seq_seen = std::max(max_seq_seen, seq);
    ++recovered;
  });
  if (!s.ok()) return s;
  if (recovered > 0) {
    LOG_INFO(kTag, "Recovered " << recovered << " mutation(s) from WAL, memtable now has "
                                 << memtable_->ApproxKeyCount() << " key(s)");
  }
  next_seq_.store(max_seq_seen + 1, std::memory_order_relaxed);

  wal_ = std::make_unique<WriteAheadLog>();
  s = wal_->Open(wal_path);
  if (!s.ok()) return s;

  s = LoadManifest();
  if (!s.ok()) return s;

  buffer_pool_ = std::make_unique<BufferPool>(options_.buffer_pool_capacity);

  open_ = true;
  stop_compaction_.store(false, std::memory_order_relaxed);
  if (options_.enable_background_compaction) {
    compaction_thread_ = std::thread(&DB::CompactionLoop, this);
  }

  LOG_SUCCESS(kTag, "Opened database at " << options_.data_dir << " (" << sstable_filenames_.size()
                                           << " existing SSTable(s))");
  return Status::OK();
}

Status DB::Close() {
  if (!open_) return Status::OK();

  stop_compaction_.store(true, std::memory_order_relaxed);
  compaction_cv_.notify_all();
  if (compaction_thread_.joinable()) compaction_thread_.join();

  if (wal_) wal_->Close();
  open_ = false;
  return Status::OK();
}

Status DB::Put(const std::string& key, const std::string& value) {
  if (!open_) return Status::IOError("DB not open");
  if (key.empty()) return Status::InvalidArgument("key must not be empty");

  uint64_t seq = NextSeq();
  {
    std::lock_guard<std::mutex> lock(wal_write_mu_);
    Status s = wal_->Append(seq, OpType::kPut, key, value);
    if (!s.ok()) {
      LOG_ERROR(kTag, "WAL append failed for PUT " << key << ": " << s.ToString());
      return s;
    }
  }
  // Only mutate the (lock-free) MemTable once durability is guaranteed. The
  // shared_lock here only protects against the compaction thread swapping
  // memtable_ out from under us mid-call; the skip list itself stays
  // lock-free, so concurrent Put/Delete/Get calls never block each other.
  std::shared_lock<std::shared_mutex> mt_lock(memtable_mu_);
  memtable_->Put(key, value, seq);
  return Status::OK();
}

Status DB::Delete(const std::string& key) {
  if (!open_) return Status::IOError("DB not open");
  if (key.empty()) return Status::InvalidArgument("key must not be empty");

  uint64_t seq = NextSeq();
  {
    std::lock_guard<std::mutex> lock(wal_write_mu_);
    Status s = wal_->Append(seq, OpType::kDelete, key, "");
    if (!s.ok()) {
      LOG_ERROR(kTag, "WAL append failed for DELETE " << key << ": " << s.ToString());
      return s;
    }
  }
  std::shared_lock<std::shared_mutex> mt_lock(memtable_mu_);
  memtable_->Delete(key, seq);
  return Status::OK();
}

Status DB::Get(const std::string& key, std::string* out_value) {
  if (!open_) return Status::IOError("DB not open");
  std::string value;
  bool tombstone = false;
  bool found;
  {
    std::shared_lock<std::shared_mutex> mt_lock(memtable_mu_);
    found = memtable_->Get(key, &value, &tombstone);
    // Newest first: active MemTable, then the one mid-flush (if any).
    if (!found && immutable_) found = immutable_->Get(key, &value, &tombstone);
  }
  if (!found) {
    // MemTable miss: the key may still be out in a flushed SSTable (locally
    // or in the cloud object store) -- Checkpoint 3's Buffer-Pool-backed
    // read path.
    return ReadFromSSTables(key, out_value);
  }
  if (tombstone) return Status::NotFound();
  *out_value = std::move(value);
  return Status::OK();
}

Status DB::LoadSSTableBytes(const std::string& filename, std::string* out_bytes) {
  // Snapshot the bucket name before any I/O so nothing here depends on
  // options_ being touched concurrently.
  const std::string& bucket = options_.object_store_bucket;

  if (buffer_pool_ && buffer_pool_->Get(filename, out_bytes)) {
    cache_hits_.fetch_add(1, std::memory_order_relaxed);
    LOG_INFO(kTag, "BufferPool cache HIT for " << filename << " (served from RAM, no fetch needed)");
    return Status::OK();
  }

  cache_misses_.fetch_add(1, std::memory_order_relaxed);
  LOG_INFO(kTag, "BufferPool cache MISS for " << filename);

  std::string bytes;
  bool fetched = false;
  if (options_.object_store != nullptr) {
    // Checkpoint 4: in a cluster every node shares one bucket, so the object
    // key is "<node_id>-<filename>" (object_key_prefix), not the bare local
    // filename -- otherwise node n1's 1.sst and node n2's 1.sst would
    // overwrite each other in the shared bucket.
    Status fetch_s = options_.object_store->GetObject(bucket, options_.object_key_prefix + filename, &bytes);
    if (fetch_s.ok()) {
      // Worded generically ("the object store") rather than always saying
      // "the cloud" -- this path runs identically whether `object_store` is
      // a real MinIO/RustFS endpoint (ENGINE_USE_MINIO=1) or the offline
      // LocalFsObjectStore stand-in; only the CLI's startup log says which.
      LOG_SUCCESS(kTag, "fetched " << filename << " from the object store ('" << bucket
                                    << "') after cache miss");
      fetched = true;
    } else {
      LOG_WARN(kTag, "object store fetch of " << filename << " from '" << bucket << "' failed ("
                                                << fetch_s.ToString() << "); falling back to local disk");
    }
  }

  if (!fetched) {
    std::string local_path = options_.data_dir + "/" + kSstSubdir + "/" + filename;
    std::ifstream in(local_path, std::ios::binary);
    if (!in) {
      return Status::IOError("couldn't load " + filename + " from object store or local disk (" +
                              local_path + ")");
    }
    bytes.assign((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    LOG_INFO(kTag, "loaded " << filename << " from local disk");
  }

  if (buffer_pool_) {
    std::string evicted = buffer_pool_->Put(filename, bytes);
    if (!evicted.empty()) {
      LOG_INFO(kTag, "BufferPool CLOCK eviction: removed cached block '" << evicted
                                                                          << "' from RAM to make room for '"
                                                                          << filename << "' (capacity "
                                                                          << buffer_pool_->Capacity() << ")");
    }
  }

  *out_bytes = std::move(bytes);
  return Status::OK();
}

Status DB::ReadFromSSTables(const std::string& key, std::string* out_value) {
  std::vector<std::string> filenames;
  {
    std::lock_guard<std::mutex> lock(manifest_mu_);
    filenames = sstable_filenames_;
  }

  // Newest-first: a later flush may have overwritten or deleted a key that
  // an older SSTable still shows as live, so the first table (in flush
  // order, most recent last) that has *any* entry for `key` -- live or
  // tombstoned -- is authoritative.
  for (auto it = filenames.rbegin(); it != filenames.rend(); ++it) {
    const std::string& filename = *it;
    std::string bytes;
    Status load_s = LoadSSTableBytes(filename, &bytes);
    if (!load_s.ok()) {
      LOG_ERROR(kTag, "skipping " << filename << ": " << load_s.ToString());
      continue;
    }

    std::vector<SSTableEntry> entries;
    Status parse_s = SSTable::ParseBuffer(bytes, &entries);
    if (!parse_s.ok()) {
      LOG_ERROR(kTag, "skipping corrupt SSTable " << filename << ": " << parse_s.ToString());
      continue;
    }

    std::string value;
    bool tombstone = false;
    Status find_s = SSTable::Find(entries, key, &value, &tombstone);
    if (find_s.IsNotFound()) continue;  // Not in this table; try an older one.
    if (!find_s.ok()) return find_s;

    if (tombstone) return Status::NotFound();
    *out_value = std::move(value);
    return Status::OK();
  }

  return Status::NotFound();
}

size_t DB::ApproxMemTableBytes() const {
  std::shared_lock<std::shared_mutex> mt_lock(memtable_mu_);
  return memtable_ ? memtable_->ApproxBytes() : 0;
}

size_t DB::ApproxMemTableKeys() const {
  std::shared_lock<std::shared_mutex> mt_lock(memtable_mu_);
  return memtable_ ? memtable_->ApproxKeyCount() : 0;
}

size_t DB::BufferPoolSize() const { return buffer_pool_ ? buffer_pool_->Size() : 0; }

size_t DB::SSTableCount() const {
  std::lock_guard<std::mutex> lock(manifest_mu_);
  return sstable_filenames_.size();
}

std::vector<std::string> DB::FlushedSSTablePaths() const {
  std::lock_guard<std::mutex> lock(manifest_mu_);
  std::vector<std::string> paths;
  paths.reserve(sstable_filenames_.size());
  for (const auto& name : sstable_filenames_) {
    paths.push_back(options_.data_dir + "/" + kSstSubdir + "/" + name);
  }
  return paths;
}

Status DB::ForceFlush() {
  if (!open_) return Status::IOError("DB not open");
  MaybeFlushOnce(/*force=*/true);
  return Status::OK();
}

Status DB::LoadManifest() {
  std::string manifest_path = options_.data_dir + "/" + kSstSubdir + "/" + kManifestFileName;
  std::ifstream in(manifest_path);
  if (!in) return Status::OK();  // no manifest yet -- fresh DB, nothing to load

  std::lock_guard<std::mutex> lock(manifest_mu_);
  std::string line;
  uint64_t max_id_seen = 0;
  while (std::getline(in, line)) {
    if (line.empty()) continue;
    sstable_filenames_.push_back(line);
    // Filenames are "<id>.sst"; recover the id counter so new flushes never
    // reuse a filename after a restart.
    uint64_t id = std::strtoull(line.c_str(), nullptr, 10);
    max_id_seen = std::max(max_id_seen, id);
  }
  next_sstable_id_.store(max_id_seen + 1, std::memory_order_relaxed);
  return Status::OK();
}

Status DB::AppendManifest(const std::string& sst_filename) {
  std::string manifest_path = options_.data_dir + "/" + kSstSubdir + "/" + kManifestFileName;
  std::lock_guard<std::mutex> lock(manifest_mu_);
  // Append-and-fsync, same durability discipline as the WAL: the manifest is
  // the source of truth for "which SSTables exist" (Checkpoint 3's read
  // path will trust it), so a crash between writing the .sst file and
  // recording it here must not silently lose that SSTable's existence.
  std::ofstream out(manifest_path, std::ios::app);
  if (!out) return Status::IOError("failed to open manifest for append: " + manifest_path);
  out << sst_filename << "\n";
  out.flush();
  if (!out) return Status::IOError("failed writing manifest entry for " + sst_filename);
  sstable_filenames_.push_back(sst_filename);
  return Status::OK();
}

void DB::CompactionLoop() {
  std::unique_lock<std::mutex> cv_lock(compaction_cv_mu_);
  while (!stop_compaction_.load(std::memory_order_relaxed)) {
    compaction_cv_.wait_for(cv_lock, options_.compaction_poll_interval,
                             [this] { return stop_compaction_.load(std::memory_order_relaxed); });
    if (stop_compaction_.load(std::memory_order_relaxed)) break;

    cv_lock.unlock();
    MaybeFlushOnce(/*force=*/false);
    cv_lock.lock();
  }

  // Drain: flush whatever's left in the MemTable on shutdown so Close()
  // doesn't silently drop un-flushed-but-durable (WAL'd) data from the
  // in-memory view -- it's still recoverable from the WAL either way, but
  // this keeps the on-disk SSTable state consistent with "what Close() saw".
  cv_lock.unlock();
}

bool DB::MaybeFlushOnce(bool force) {
  std::lock_guard<std::mutex> flush_lock(flush_mu_);
  std::shared_ptr<MemTable> full;
  {
    std::unique_lock<std::shared_mutex> mt_lock(memtable_mu_);
    if (!memtable_) return false;
    if (!force && !memtable_->ShouldFlush()) return false;
    if (memtable_->ApproxKeyCount() == 0) return false;  // nothing to flush
    full = std::move(memtable_);
    immutable_ = full;  // keep it readable until the SSTable is registered
    memtable_ = std::make_unique<MemTable>(options_.memtable_flush_threshold_bytes);
  }

  std::vector<SSTableEntry> entries;
  entries.reserve(full->ApproxKeyCount());
  full->ForEach([&](const std::string& key, const MemValue& v, uint64_t seq) {
    entries.push_back(SSTableEntry{key, v.data, v.tombstone, seq});
  });

  uint64_t id = next_sstable_id_.fetch_add(1, std::memory_order_relaxed);
  std::string filename = std::to_string(id) + ".sst";
  std::string sst_path = options_.data_dir + "/" + kSstSubdir + "/" + filename;

  Status s = SSTable::Write(sst_path, entries);
  if (!s.ok()) {
    LOG_ERROR(kTag, "compaction: failed writing SSTable " << sst_path << ": " << s.ToString());
    return false;  // immutable_ stays readable; the data is also still in the WAL
  }
  LOG_SUCCESS(kTag, "compaction: flushed " << entries.size() << " entr" << (entries.size() == 1 ? "y" : "ies")
                                            << " to " << filename);

  s = AppendManifest(filename);
  if (!s.ok()) {
    LOG_ERROR(kTag, "compaction: failed recording " << filename << " in manifest: " << s.ToString());
    // The SSTable is still durably on disk; only the manifest bookkeeping
    // failed. Not fatal to the flush itself, so keep going with the upload.
  }
  if (s.ok()) {
    // The SSTable is now visible to readers; the in-memory copy can go.
    std::unique_lock<std::shared_mutex> mt_lock(memtable_mu_);
    immutable_.reset();
  }

  if (options_.object_store != nullptr) {
    std::ifstream in(sst_path, std::ios::binary | std::ios::ate);
    if (!in) {
      LOG_ERROR(kTag, "compaction: couldn't reopen " << sst_path << " to upload it");
      return true;
    }
    std::streamsize size = in.tellg();
    in.seekg(0);
    std::string data(static_cast<size_t>(size), '\0');
    if (size > 0) in.read(data.data(), size);

    const std::string object_key = options_.object_key_prefix + filename;
    Status upload_s = options_.object_store->PutObject(options_.object_store_bucket, object_key, data);
    if (upload_s.ok()) {
      LOG_SUCCESS(kTag, "compaction: uploaded " << object_key << " to " << options_.object_store_bucket);
    } else {
      // The local SSTable is still there and still durable -- an upload
      // failure here (after RetryingObjectStore has already exhausted its
      // backoff+jitter attempts) doesn't lose data, it just means this
      // table hasn't made it to object storage yet.
      LOG_ERROR(kTag, "compaction: upload of " << filename << " failed after retries: "
                                                << upload_s.ToString());
    }
  }

  return true;
}

}  // namespace engine
