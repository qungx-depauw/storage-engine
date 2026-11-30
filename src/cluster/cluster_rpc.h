#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include "common/status.h"

namespace engine {

// ---------------------------------------------------------------------------
// Transport-neutral cluster RPC layer (Checkpoint 4).
//
// The cluster logic (cluster_node.h) only ever talks to these interfaces, so
// it neither knows nor cares whether bytes move over gRPC (proto/cluster.proto,
// grpc_transport.cc) or over the plain-TCP fallback (tcp_transport.cc). Both
// implement the same five calls: Put / Get / Delete (the key-value surface),
// Heartbeat (liveness) and Info (cluster health for the CLI).
//
// Application-level outcomes -- OK, NotFound, IOError from the owner's
// engine -- travel INSIDE the reply (RpcReply::status) so a GET miss is a
// normal answer. Only "the call itself didn't complete" (connect refused,
// timeout, connection reset, gRPC UNAVAILABLE) is reported as
// Status::NetworkError, and that is the one status the forwarding path
// retries with exponential backoff + jitter.
// ---------------------------------------------------------------------------

struct RpcReply {
  Status status;
  std::string value;      // GET payload (empty otherwise)
  std::string served_by;  // node id of the node whose engine executed the op
};

struct MemberInfo {
  std::string node_id;
  std::string address;               // host:port ("" until known)
  std::string state = "UNKNOWN";     // SELF | UP | DOWN | UNKNOWN
  int64_t ms_since_heartbeat = -1;   // -1 for self / never heard from
  bool is_self = false;
};

// Everything `HEALTH` shows for one node: the member table as that node sees
// it, plus request counters and local engine stats.
struct NodeInfo {
  std::string node_id;
  uint32_t virtual_nodes = 150;
  std::vector<MemberInfo> members;

  uint64_t client_requests = 0;     // PUT/GET/DELETE received directly from clients
  uint64_t served_locally = 0;      // ops executed against this node's own engine
  uint64_t forwarded_out = 0;       // ops this node routed on to the owning peer
  uint64_t received_forwarded = 0;  // ops a peer routed to this node
  uint64_t forward_retries = 0;     // retries absorbed by backoff + jitter
  uint64_t forward_failures = 0;    // forwards that failed (retries exhausted / owner down)
  uint64_t memtable_keys = 0;
  uint64_t sstables = 0;
  uint64_t cache_hits = 0;
  uint64_t cache_misses = 0;
};

// What a node does when an RPC arrives. Implemented by ClusterNode; invoked
// by the server transport's threads, so implementations must be thread-safe.
// `forwarded_from` is empty for a request straight from a client, or the
// sending node's id for one a peer routed here (such a request is executed
// locally, never re-routed, which makes forwarding loops impossible).
class ClusterRpcHandler {
 public:
  virtual ~ClusterRpcHandler() = default;
  virtual RpcReply HandlePut(const std::string& key, const std::string& value,
                             const std::string& forwarded_from) = 0;
  virtual RpcReply HandleGet(const std::string& key, const std::string& forwarded_from) = 0;
  virtual RpcReply HandleDelete(const std::string& key, const std::string& forwarded_from) = 0;
  virtual RpcReply HandleHeartbeat(const std::string& from_node_id) = 0;
  virtual Status HandleInfo(NodeInfo* out) = 0;
};

// Client side: how a node (or the CLI / benchmark) calls a node at `addr`
// ("host:port"). Implementations must be thread-safe.
class ClusterClientTransport {
 public:
  virtual ~ClusterClientTransport() = default;
  virtual std::string Name() const = 0;  // "gRPC" or "TCP", for log lines

  virtual RpcReply Put(const std::string& addr, const std::string& key, const std::string& value,
                       const std::string& forwarded_from, std::chrono::milliseconds timeout) = 0;
  virtual RpcReply Get(const std::string& addr, const std::string& key,
                       const std::string& forwarded_from, std::chrono::milliseconds timeout) = 0;
  virtual RpcReply Delete(const std::string& addr, const std::string& key,
                          const std::string& forwarded_from, std::chrono::milliseconds timeout) = 0;
  virtual RpcReply Heartbeat(const std::string& addr, const std::string& from_node_id,
                             std::chrono::milliseconds timeout) = 0;
  virtual Status Info(const std::string& addr, NodeInfo* out, std::chrono::milliseconds timeout) = 0;
};

// Server side: listens on `listen_addr` and dispatches incoming RPCs to
// `handler` until Stop(). "host:0" binds an ephemeral port (tests, the
// in-process benchmark); port() reports the one actually bound.
class ClusterServerTransport {
 public:
  virtual ~ClusterServerTransport() = default;
  virtual std::string Name() const = 0;
  virtual Status Start(const std::string& listen_addr, ClusterRpcHandler* handler) = 0;
  virtual void Stop() = 0;
  virtual uint16_t port() const = 0;
};

// Splits "host:port". Returns false on anything malformed.
inline bool ParseHostPort(const std::string& addr, std::string* host, uint16_t* port) {
  size_t colon = addr.rfind(':');
  if (colon == std::string::npos || colon == 0 || colon + 1 >= addr.size()) return false;
  try {
    int p = std::stoi(addr.substr(colon + 1));
    if (p < 0 || p > 65535) return false;
    *host = addr.substr(0, colon);
    *port = static_cast<uint16_t>(p);
  } catch (...) {
    return false;
  }
  return true;
}

}  // namespace engine
