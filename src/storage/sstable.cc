#include "storage/sstable.h"

#include <algorithm>
#include <cstdio>
#include <cstring>

#include "common/crc32.h"

namespace engine {

namespace {
void AppendU32(std::string* buf, uint32_t v) {
  buf->append(reinterpret_cast<const char*>(&v), sizeof(v));
}
void AppendU64(std::string* buf, uint64_t v) {
  buf->append(reinterpret_cast<const char*>(&v), sizeof(v));
}

constexpr uint32_t kMagic = 0x53535442;  // "SSTB"
}  // namespace

Status SSTable::Write(const std::string& path, const std::vector<SSTableEntry>& entries) {
  std::FILE* f = std::fopen(path.c_str(), "wb");
  if (!f) return Status::IOError("failed to create SSTable file: " + path);

  std::string header;
  AppendU32(&header, kMagic);
  AppendU64(&header, entries.size());
  if (std::fwrite(header.data(), 1, header.size(), f) != header.size()) {
    std::fclose(f);
    return Status::IOError("failed writing SSTable header");
  }

  for (const auto& e : entries) {
    std::string payload;
    AppendU64(&payload, e.seq);
    payload.push_back(e.tombstone ? 1 : 0);
    AppendU32(&payload, static_cast<uint32_t>(e.key.size()));
    AppendU32(&payload, static_cast<uint32_t>(e.value.size()));
    payload.append(e.key);
    payload.append(e.value);

    uint32_t crc = Crc32(payload.data(), payload.size());
    std::string record;
    AppendU32(&record, crc);
    record.append(payload);

    if (std::fwrite(record.data(), 1, record.size(), f) != record.size()) {
      std::fclose(f);
      return Status::IOError("failed writing SSTable record");
    }
  }

  std::fflush(f);
  std::fclose(f);
  return Status::OK();
}

Status SSTable::Load(const std::string& path, std::vector<SSTableEntry>* out) {
  std::FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return Status::IOError("failed to open SSTable file: " + path);

  std::string data;
  char buf[65536];
  size_t n;
  while ((n = std::fread(buf, 1, sizeof(buf), f)) > 0) {
    data.append(buf, n);
  }
  bool had_error = std::ferror(f) != 0;
  std::fclose(f);
  if (had_error) return Status::IOError("failed reading SSTable file: " + path);

  Status s = ParseBuffer(data, out);
  if (!s.ok() && s.IsCorruption()) {
    // Reattach the path so a bad-magic/CRC error is actionable in logs.
    return Status::Corruption(s.message() + " (" + path + ")");
  }
  return s;
}

Status SSTable::ParseBuffer(const std::string& data, std::vector<SSTableEntry>* out) {
  size_t pos = 0;
  auto read_bytes = [&](void* dst, size_t want) -> bool {
    if (pos + want > data.size()) return false;
    std::memcpy(dst, data.data() + pos, want);
    pos += want;
    return true;
  };

  uint32_t magic = 0;
  uint64_t count = 0;
  if (!read_bytes(&magic, sizeof(magic)) || magic != kMagic) {
    return Status::Corruption("bad SSTable magic");
  }
  if (!read_bytes(&count, sizeof(count))) {
    return Status::Corruption("truncated SSTable header");
  }

  out->clear();
  out->reserve(count);
  for (uint64_t i = 0; i < count; ++i) {
    uint32_t crc = 0;
    uint64_t seq = 0;
    uint8_t tombstone_byte = 0;
    uint32_t key_len = 0, val_len = 0;
    if (!read_bytes(&crc, sizeof(crc)) || !read_bytes(&seq, sizeof(seq)) ||
        !read_bytes(&tombstone_byte, sizeof(tombstone_byte)) || !read_bytes(&key_len, sizeof(key_len)) ||
        !read_bytes(&val_len, sizeof(val_len))) {
      return Status::Corruption("truncated SSTable record fields");
    }
    std::string key(key_len, '\0');
    std::string value(val_len, '\0');
    if ((key_len > 0 && !read_bytes(key.data(), key_len)) ||
        (val_len > 0 && !read_bytes(value.data(), val_len))) {
      return Status::Corruption("truncated SSTable payload");
    }

    std::string payload;
    AppendU64(&payload, seq);
    payload.push_back(static_cast<char>(tombstone_byte));
    AppendU32(&payload, key_len);
    AppendU32(&payload, val_len);
    payload.append(key);
    payload.append(value);
    if (Crc32(payload.data(), payload.size()) != crc) {
      return Status::Corruption("CRC mismatch in SSTable record");
    }

    out->push_back(SSTableEntry{std::move(key), std::move(value), tombstone_byte != 0, seq});
  }
  return Status::OK();
}

Status SSTable::Find(const std::vector<SSTableEntry>& entries, const std::string& key,
                      std::string* out_value, bool* out_tombstone) {
  auto it = std::lower_bound(entries.begin(), entries.end(), key,
                              [](const SSTableEntry& e, const std::string& k) { return e.key < k; });
  if (it == entries.end() || it->key != key) return Status::NotFound();
  *out_value = it->value;
  *out_tombstone = it->tombstone;
  return Status::OK();
}

Status SSTable::Get(const std::string& path, const std::string& key, std::string* out_value,
                     bool* out_tombstone) {
  std::vector<SSTableEntry> entries;
  Status s = Load(path, &entries);
  if (!s.ok()) return s;
  return Find(entries, key, out_value, out_tombstone);
}

}  // namespace engine
