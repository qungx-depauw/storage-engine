#pragma once

#include <cstdint>
#include <cstdio>
#include <functional>
#include <string>

#include "common/status.h"

namespace engine {

enum class OpType : uint8_t { kPut = 0, kDelete = 1 };

// Write-Ahead Log: every mutation is appended here and fsync'd to local
// NVMe *before* it is applied to the MemTable, so a crash between the two
// can never lose an acknowledged write. On startup the DB replays the WAL
// to rebuild the MemTable.
//
// On-disk record layout (little-endian, all integers fixed-width so replay
// doesn't need to trust length-prefixed length prefixes):
//   [ crc32   : 4 bytes ] over everything after this field
//   [ seq     : 8 bytes ]
//   [ op      : 1 byte  ]  0 = PUT, 1 = DELETE
//   [ key_len : 4 bytes ]
//   [ val_len : 4 bytes ]
//   [ key     : key_len bytes ]
//   [ value   : val_len bytes ]  (absent for DELETE)
class WriteAheadLog {
 public:
  using ReplayCallback =
      std::function<void(uint64_t seq, OpType op, const std::string& key, const std::string& value)>;

  WriteAheadLog() = default;
  ~WriteAheadLog();

  WriteAheadLog(const WriteAheadLog&) = delete;
  WriteAheadLog& operator=(const WriteAheadLog&) = delete;

  // Opens (creating if needed) the WAL file at `path` for appending.
  Status Open(const std::string& path);

  // Appends one record and fsyncs before returning, guaranteeing durability
  // for the returned Status::OK() case.
  Status Append(uint64_t seq, OpType op, const std::string& key, const std::string& value);

  // Flushes buffered writes and calls fsync/fdatasync explicitly. Append()
  // already does this per-record; exposed separately for tests/benchmarks.
  Status Sync();

  Status Close();

  // Replays every well-formed record in `path` in order, invoking `cb` for
  // each. If the file ends in a torn/partial record (as can happen after a
  // crash mid-write), replay stops at the last complete record instead of
  // failing, matching standard WAL recovery semantics.
  static Status Replay(const std::string& path, const ReplayCallback& cb);

  const std::string& path() const { return path_; }

 private:
  std::string path_;
  std::FILE* file_ = nullptr;
};

}  // namespace engine
