#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "common/status.h"
#include "memtable/memtable.h"

namespace engine {

struct SSTableEntry {
  std::string key;
  std::string value;
  bool tombstone;
  uint64_t seq;
};

// SSTable (Sorted String Table): the immutable, on-disk serialization of a
// flushed MemTable. Checkpoint 1 needs no compaction, so this class is
// deliberately minimal today: a simple flat binary format (sorted-key
// records with CRC per record, mirroring the WAL's record framing) that a
// background compaction thread (Checkpoint 2) will call Write() on after
// swapping out a full MemTable, and that the read path (Checkpoint 3) will
// call Read()/Get() on for a buffer-pool cache miss.
//
// What's real here: the binary format, Write()/Load()/Get() against local
// disk. What's still a stub for later checkpoints: multi-SSTable merge
// compaction, bloom filters, and block-level indexing for large tables —
// noted inline below rather than pretending they're implemented.
class SSTable {
 public:
  // Serializes `entries` (must already be sorted by key -- MemTable::ForEach
  // provides that order) to `path`.
  static Status Write(const std::string& path, const std::vector<SSTableEntry>& entries);

  // Loads an entire SSTable into memory. Fine for Checkpoint 1/2-scale
  // tables; Checkpoint 3's Buffer Pool Manager is what makes repeated reads
  // of the same table cheap, by caching the raw bytes (see ParseBuffer
  // below) instead of re-reading/re-parsing from disk or the object store
  // every time.
  static Status Load(const std::string& path, std::vector<SSTableEntry>* out);

  // Checkpoint 3: parses an SSTable already sitting in memory -- either
  // read straight off local disk or fetched from the cloud object store on
  // a Buffer Pool cache miss (DB::Get's read path, db.cc) -- without going
  // back to a file at all. Load() above is just
  // "read the whole file into a string, then ParseBuffer() it".
  static Status ParseBuffer(const std::string& data, std::vector<SSTableEntry>* out);

  // Point lookup against entries already loaded/parsed (binary search,
  // since MemTable::ForEach/Write guarantee key-sorted order).
  static Status Find(const std::vector<SSTableEntry>& entries, const std::string& key,
                      std::string* out_value, bool* out_tombstone);

  // Point lookup straight from disk. Current implementation does a full
  // Load() + Find(); TODO(checkpoint-4+): replace with a sparse block index
  // once the on-disk format gains block boundaries.
  static Status Get(const std::string& path, const std::string& key, std::string* out_value,
                     bool* out_tombstone);
};

}  // namespace engine
