#include "wal/wal.h"

#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <vector>

#include "common/crc32.h"
#include "common/logger.h"

namespace engine {

namespace {
constexpr const char* kTag = "WAL";

void AppendU32(std::string* buf, uint32_t v) {
  buf->append(reinterpret_cast<const char*>(&v), sizeof(v));
}
void AppendU64(std::string* buf, uint64_t v) {
  buf->append(reinterpret_cast<const char*>(&v), sizeof(v));
}

bool ReadExact(std::FILE* f, void* dst, size_t n) { return std::fread(dst, 1, n, f) == n; }
}  // namespace

WriteAheadLog::~WriteAheadLog() { Close(); }

Status WriteAheadLog::Open(const std::string& path) {
  path_ = path;
  file_ = std::fopen(path.c_str(), "ab+");
  if (!file_) {
    return Status::IOError("failed to open WAL '" + path + "': " + std::strerror(errno));
  }
  LOG_INFO(kTag, "Opened WAL at " << path);
  return Status::OK();
}

Status WriteAheadLog::Append(uint64_t seq, OpType op, const std::string& key,
                              const std::string& value) {
  if (!file_) return Status::IOError("WAL not open");
  if (key.size() > UINT32_MAX || value.size() > UINT32_MAX) {
    return Status::InvalidArgument("key/value too large for WAL record");
  }

  std::string payload;  // everything covered by the CRC, i.e. after the crc field
  AppendU64(&payload, seq);
  payload.push_back(static_cast<char>(op));
  AppendU32(&payload, static_cast<uint32_t>(key.size()));
  AppendU32(&payload, static_cast<uint32_t>(value.size()));
  payload.append(key);
  payload.append(value);

  uint32_t crc = Crc32(payload.data(), payload.size());

  std::string record;
  record.reserve(4 + payload.size());
  AppendU32(&record, crc);
  record.append(payload);

  if (std::fwrite(record.data(), 1, record.size(), file_) != record.size()) {
    return Status::IOError(std::string("WAL write failed: ") + std::strerror(errno));
  }
  return Sync();
}

Status WriteAheadLog::Sync() {
  if (!file_) return Status::IOError("WAL not open");
  if (std::fflush(file_) != 0) {
    return Status::IOError(std::string("WAL fflush failed: ") + std::strerror(errno));
  }
  int fd = fileno(file_);
#if defined(__APPLE__)
  if (fsync(fd) != 0) {
#else
  if (fdatasync(fd) != 0) {
#endif
    return Status::IOError(std::string("WAL fsync failed: ") + std::strerror(errno));
  }
  return Status::OK();
}

Status WriteAheadLog::Close() {
  if (file_) {
    std::fclose(file_);
    file_ = nullptr;
  }
  return Status::OK();
}

Status WriteAheadLog::Replay(const std::string& path, const ReplayCallback& cb) {
  std::FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) {
    // No WAL yet is not an error: fresh DB.
    return Status::OK();
  }

  size_t records_replayed = 0;
  while (true) {
    uint32_t crc = 0;
    if (!ReadExact(f, &crc, sizeof(crc))) break;  // clean EOF or torn record: stop.

    uint64_t seq = 0;
    uint8_t op_byte = 0;
    uint32_t key_len = 0, val_len = 0;
    if (!ReadExact(f, &seq, sizeof(seq))) break;
    if (!ReadExact(f, &op_byte, sizeof(op_byte))) break;
    if (!ReadExact(f, &key_len, sizeof(key_len))) break;
    if (!ReadExact(f, &val_len, sizeof(val_len))) break;

    std::string key(key_len, '\0');
    std::string value(val_len, '\0');
    if (key_len > 0 && !ReadExact(f, key.data(), key_len)) break;
    if (val_len > 0 && !ReadExact(f, value.data(), val_len)) break;

    std::string payload;
    payload.reserve(8 + 1 + 4 + 4 + key_len + val_len);
    AppendU64(&payload, seq);
    payload.push_back(static_cast<char>(op_byte));
    AppendU32(&payload, key_len);
    AppendU32(&payload, val_len);
    payload.append(key);
    payload.append(value);

    uint32_t expected_crc = Crc32(payload.data(), payload.size());
    if (expected_crc != crc) {
      LOG_WARN(kTag, "CRC mismatch at record " << records_replayed
                                                << ", stopping replay (likely torn write)");
      break;
    }

    if (op_byte != static_cast<uint8_t>(OpType::kPut) &&
        op_byte != static_cast<uint8_t>(OpType::kDelete)) {
      LOG_WARN(kTag, "Unknown op byte " << static_cast<int>(op_byte) << ", stopping replay");
      break;
    }

    cb(seq, static_cast<OpType>(op_byte), key, value);
    ++records_replayed;
  }

  std::fclose(f);
  LOG_INFO(kTag, "Replayed " << records_replayed << " record(s) from " << path);
  return Status::OK();
}

}  // namespace engine
