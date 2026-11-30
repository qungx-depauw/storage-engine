#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include "cluster/cluster_rpc.h"

namespace engine {

// Tiny big-endian binary serialiser used by the plain-TCP cluster transport
// (tcp_transport.cc). gRPC does its own serialisation via protobuf; this
// exists only so the fallback transport has a wire format.
//
// Frame:    [u32 length][length bytes of payload]
// Request:  payload = [u8 method][method-specific fields]
// Response: payload = [u8 status code][str message][str served_by][body]
//
// WireReader never reads past the end of its buffer: every accessor returns
// false on truncated or malformed input instead, so a corrupt or hostile
// frame can fail a call but can't crash the node.
class WireWriter {
 public:
  void U8(uint8_t v) { buf_.push_back(static_cast<char>(v)); }
  void U32(uint32_t v) {
    for (int i = 3; i >= 0; --i) buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
  }
  void U64(uint64_t v) {
    for (int i = 7; i >= 0; --i) buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
  }
  void Str(const std::string& s) {
    U32(static_cast<uint32_t>(s.size()));
    buf_.append(s);
  }
  const std::string& data() const { return buf_; }
  std::string Take() { return std::move(buf_); }

 private:
  std::string buf_;
};

class WireReader {
 public:
  WireReader(const char* data, size_t size) : p_(data), n_(size) {}

  bool U8(uint8_t* out) {
    if (n_ - pos_ < 1) return false;
    *out = static_cast<uint8_t>(p_[pos_++]);
    return true;
  }
  bool U32(uint32_t* out) {
    if (n_ - pos_ < 4) return false;
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v = (v << 8) | static_cast<uint8_t>(p_[pos_++]);
    *out = v;
    return true;
  }
  bool U64(uint64_t* out) {
    if (n_ - pos_ < 8) return false;
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v = (v << 8) | static_cast<uint8_t>(p_[pos_++]);
    *out = v;
    return true;
  }
  bool Str(std::string* out) {
    uint32_t len = 0;
    if (!U32(&len)) return false;
    if (n_ - pos_ < len) return false;
    out->assign(p_ + pos_, len);
    pos_ += len;
    return true;
  }
  size_t remaining() const { return n_ - pos_; }

 private:
  const char* p_;
  size_t n_;
  size_t pos_ = 0;
};

inline void EncodeNodeInfo(WireWriter* w, const NodeInfo& info) {
  w->Str(info.node_id);
  w->U32(info.virtual_nodes);
  w->U32(static_cast<uint32_t>(info.members.size()));
  for (const auto& m : info.members) {
    w->Str(m.node_id);
    w->Str(m.address);
    w->Str(m.state);
    w->U64(static_cast<uint64_t>(m.ms_since_heartbeat));
    w->U8(m.is_self ? 1 : 0);
  }
  w->U64(info.client_requests);
  w->U64(info.served_locally);
  w->U64(info.forwarded_out);
  w->U64(info.received_forwarded);
  w->U64(info.forward_retries);
  w->U64(info.forward_failures);
  w->U64(info.memtable_keys);
  w->U64(info.sstables);
  w->U64(info.cache_hits);
  w->U64(info.cache_misses);
}

inline bool DecodeNodeInfo(WireReader* r, NodeInfo* info) {
  uint32_t member_count = 0;
  if (!r->Str(&info->node_id) || !r->U32(&info->virtual_nodes) || !r->U32(&member_count)) return false;
  // Each member needs at least 3 length prefixes + 8 + 1 bytes; reject
  // counts that can't possibly fit in what's left of the frame.
  if (member_count > r->remaining()) return false;
  info->members.clear();
  for (uint32_t i = 0; i < member_count; ++i) {
    MemberInfo m;
    uint64_t ms = 0;
    uint8_t self = 0;
    if (!r->Str(&m.node_id) || !r->Str(&m.address) || !r->Str(&m.state) || !r->U64(&ms) || !r->U8(&self)) {
      return false;
    }
    m.ms_since_heartbeat = static_cast<int64_t>(ms);
    m.is_self = self != 0;
    info->members.push_back(std::move(m));
  }
  return r->U64(&info->client_requests) && r->U64(&info->served_locally) && r->U64(&info->forwarded_out) &&
         r->U64(&info->received_forwarded) && r->U64(&info->forward_retries) &&
         r->U64(&info->forward_failures) && r->U64(&info->memtable_keys) && r->U64(&info->sstables) &&
         r->U64(&info->cache_hits) && r->U64(&info->cache_misses);
}

}  // namespace engine
