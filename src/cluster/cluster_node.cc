#include "cluster/cluster_node.h"

#include <algorithm>
#include <cstdio>
#include <optional>
#include <utility>
#include <vector>

#include "common/logger.h"

namespace engine {

namespace {

std::string ShortKey(const std::string& key) {
  return key.size() > 40 ? key.substr(0, 37) + "..." : key;
}

std::string HexHash(uint64_t h) {
  char buf[24];
  std::snprintf(buf, sizeof(buf), "0x%016llx", static_cast<unsigned long long>(h));
  return buf;
}

std::string Outcome(const Status& s) {
  if (s.ok()) return "OK";
  if (s.IsNotFound()) return "not found";
  return s.ToString();
}

int64_t MicrosSince(std::chrono::steady_clock::time_point t0) {
  return std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - t0).count();
}

RpcReply Failure(Status s) {
  RpcReply r;
  r.status = std::move(s);
  return r;
}

}  // namespace

ClusterNode::ClusterNode(ClusterNodeOptions opts, std::unique_ptr<ClusterServerTransport> server,
                         std::shared_ptr<ClusterClientTransport> client)
    : opts_(std::move(opts)),
      tag_("Node[" + opts_.node_id + "]"),
      ring_(opts_.virtual_nodes),
      server_(std::move(server)),
      client_(std::move(client)) {
  ring_.AddNode(opts_.node_id);
  members_[opts_.node_id];  // make sure self is always a member
  for (const auto& id : opts_.member_ids) {
    ring_.AddNode(id);
    members_[id];
  }
  for (const auto& [id, addr] : opts_.member_addrs) {
    auto it = members_.find(id);
    if (it != members_.end()) it->second.address = addr;
  }
}

ClusterNode::~ClusterNode() { Stop(); }

Status ClusterNode::Start() {
  if (started_.load()) return Status::InvalidArgument("node " + opts_.node_id + " already started");
  if (opts_.db.object_key_prefix.empty()) opts_.db.object_key_prefix = opts_.node_id + "-";

  Status s = db_.Open(opts_.db);
  if (!s.ok()) return s;
  s = server_->Start(opts_.listen_addr, this);
  if (!s.ok()) {
    db_.Close();
    return s;
  }

  std::string host;
  uint16_t configured_port = 0;
  ParseHostPort(opts_.listen_addr, &host, &configured_port);
  if (host.empty() || host == "0.0.0.0") host = "127.0.0.1";
  const std::string self_addr = host + ":" + std::to_string(server_->port());
  {
    std::unique_lock<std::shared_mutex> lock(members_mu_);
    members_[opts_.node_id].address = self_addr;
  }

  started_.store(true);
  stop_hb_.store(false);
  heartbeat_thread_ = std::thread([this] { HeartbeatLoop(); });
  LOG_SUCCESS(tag_, "listening on " << self_addr << " via " << server_->Name() << " ("
                                     << ring_.NodeCount() << "-node ring, " << opts_.virtual_nodes
                                     << " virtual nodes each)");
  return Status::OK();
}

Status ClusterNode::Stop() {
  if (!started_.load() || stopped_.exchange(true)) return Status::OK();
  {
    std::lock_guard<std::mutex> lock(hb_mu_);
    stop_hb_.store(true);
  }
  hb_cv_.notify_all();
  if (heartbeat_thread_.joinable()) heartbeat_thread_.join();
  server_->Stop();
  return db_.Close();
}

std::string ClusterNode::address() const {
  std::shared_lock<std::shared_mutex> lock(members_mu_);
  auto it = members_.find(opts_.node_id);
  return it == members_.end() ? "" : it->second.address;
}

void ClusterNode::SetMemberAddress(const std::string& node_id, const std::string& address) {
  std::unique_lock<std::shared_mutex> lock(members_mu_);
  auto it = members_.find(node_id);
  if (it != members_.end()) it->second.address = address;
}

// ---------------------------------------------------------------------------
// Local execution against this node's own engine
// ---------------------------------------------------------------------------

RpcReply ClusterNode::LocalPut(const std::string& key, const std::string& value) {
  served_locally_.fetch_add(1, std::memory_order_relaxed);
  RpcReply r;
  r.status = db_.Put(key, value);
  r.served_by = opts_.node_id;
  return r;
}

RpcReply ClusterNode::LocalGet(const std::string& key) {
  served_locally_.fetch_add(1, std::memory_order_relaxed);
  RpcReply r;
  r.status = db_.Get(key, &r.value);
  if (!r.status.ok()) r.value.clear();
  r.served_by = opts_.node_id;
  return r;
}

RpcReply ClusterNode::LocalDelete(const std::string& key) {
  served_locally_.fetch_add(1, std::memory_order_relaxed);
  RpcReply r;
  r.status = db_.Delete(key);
  r.served_by = opts_.node_id;
  return r;
}

// ---------------------------------------------------------------------------
// Routing + forwarding
// ---------------------------------------------------------------------------

template <typename RemoteFn>
RpcReply ClusterNode::ForwardWithRetry(const std::string& owner, const char* op, const std::string& key,
                                       RemoteFn&& remote) {
  std::string addr;
  PeerState state = PeerState::kUnknown;
  {
    std::shared_lock<std::shared_mutex> lock(members_mu_);
    auto it = members_.find(owner);
    if (it != members_.end()) {
      addr = it->second.address;
      state = it->second.state;
    }
  }
  if (addr.empty()) {
    forward_failures_.fetch_add(1, std::memory_order_relaxed);
    return Failure(Status::NetworkError("no address known for owner node " + owner));
  }
  if (state == PeerState::kDown) {
    // Heartbeats say the owner is gone; don't burn a whole backoff cycle (and
    // the caller's time) proving it again on every request.
    forward_failures_.fetch_add(1, std::memory_order_relaxed);
    return Failure(Status::NetworkError("owner node " + owner + " is DOWN (missed heartbeats)"));
  }

  forwarded_out_.fetch_add(1, std::memory_order_relaxed);
  const int max_attempts = opts_.forward_backoff.max_attempts;
  std::optional<ExponentialBackoff> backoff;  // built lazily: the happy path never retries
  RpcReply reply;
  for (int attempt = 0; attempt < max_attempts; ++attempt) {
    reply = remote(addr);
    if (!reply.status.IsNetworkError()) return reply;  // OK / NotFound / engine error: a real answer
    if (attempt + 1 >= max_attempts) break;
    forward_retries_.fetch_add(1, std::memory_order_relaxed);
    if (opts_.log_requests) {
      LOG_WARN(tag_, op << " " << ShortKey(key) << " -> " << owner << ": " << reply.status.message()
                        << "; retry " << (attempt + 1) << "/" << (max_attempts - 1)
                        << " after exponential backoff + jitter");
    }
    if (!backoff) backoff.emplace(opts_.forward_backoff);
    backoff->Sleep(attempt);
  }
  forward_failures_.fetch_add(1, std::memory_order_relaxed);
  reply.status = Status::NetworkError("owner node " + owner + " unreachable after " +
                                       std::to_string(max_attempts) + " attempts: " + reply.status.message());
  return reply;
}

template <typename LocalFn, typename RemoteFn>
RpcReply ClusterNode::Coordinate(const char* op, const std::string& key, LocalFn&& local, RemoteFn&& remote) {
  client_requests_.fetch_add(1, std::memory_order_relaxed);
  const auto t0 = std::chrono::steady_clock::now();
  const std::string owner = ring_.Route(key);
  if (owner.empty()) return Failure(Status::InvalidArgument("cluster ring is empty"));

  if (owner == opts_.node_id) {
    RpcReply r = local();
    if (opts_.log_requests) {
      LOG_INFO(tag_, op << " " << ShortKey(key) << "  hash=" << HexHash(ring_.HashKey(key)) << "  owner=" << owner
                        << " (this node) -> executed locally: " << Outcome(r.status) << "  ["
                        << MicrosSince(t0) << " us]");
    }
    return r;
  }

  RpcReply r = ForwardWithRetry(owner, op, key, remote);
  if (opts_.log_requests) {
    if (r.status.IsNetworkError()) {
      LOG_ERROR(tag_, op << " " << ShortKey(key) << "  hash=" << HexHash(ring_.HashKey(key)) << "  owner=" << owner
                         << " -> forward FAILED: " << r.status.message());
    } else {
      LOG_SUCCESS(tag_, op << " " << ShortKey(key) << "  hash=" << HexHash(ring_.HashKey(key)) << "  owner=" << owner
                           << " -> forwarded via " << client_->Name() << ": " << Outcome(r.status) << "  ["
                           << MicrosSince(t0) << " us]");
    }
  }
  return r;
}

RpcReply ClusterNode::Put(const std::string& key, const std::string& value) {
  return Coordinate(
      "PUT", key, [&] { return LocalPut(key, value); },
      [&](const std::string& addr) { return client_->Put(addr, key, value, opts_.node_id, opts_.rpc_timeout); });
}

RpcReply ClusterNode::Get(const std::string& key) {
  return Coordinate(
      "GET", key, [&] { return LocalGet(key); },
      [&](const std::string& addr) { return client_->Get(addr, key, opts_.node_id, opts_.rpc_timeout); });
}

RpcReply ClusterNode::Delete(const std::string& key) {
  return Coordinate(
      "DELETE", key, [&] { return LocalDelete(key); },
      [&](const std::string& addr) { return client_->Delete(addr, key, opts_.node_id, opts_.rpc_timeout); });
}

// ---------------------------------------------------------------------------
// RPC handlers
// ---------------------------------------------------------------------------

RpcReply ClusterNode::HandlePut(const std::string& key, const std::string& value,
                                const std::string& forwarded_from) {
  if (forwarded_from.empty()) return Put(key, value);  // straight from a client: coordinate it
  received_forwarded_.fetch_add(1, std::memory_order_relaxed);
  RpcReply r = LocalPut(key, value);
  if (opts_.log_requests) {
    LOG_INFO(tag_, "PUT " << ShortKey(key) << "  <- forwarded by " << forwarded_from << " via "
                          << server_->Name() << " -> stored locally: " << Outcome(r.status));
  }
  return r;
}

RpcReply ClusterNode::HandleGet(const std::string& key, const std::string& forwarded_from) {
  if (forwarded_from.empty()) return Get(key);
  received_forwarded_.fetch_add(1, std::memory_order_relaxed);
  RpcReply r = LocalGet(key);
  if (opts_.log_requests) {
    LOG_INFO(tag_, "GET " << ShortKey(key) << "  <- forwarded by " << forwarded_from << " via "
                          << server_->Name() << " -> read locally: " << Outcome(r.status));
  }
  return r;
}

RpcReply ClusterNode::HandleDelete(const std::string& key, const std::string& forwarded_from) {
  if (forwarded_from.empty()) return Delete(key);
  received_forwarded_.fetch_add(1, std::memory_order_relaxed);
  RpcReply r = LocalDelete(key);
  if (opts_.log_requests) {
    LOG_INFO(tag_, "DELETE " << ShortKey(key) << "  <- forwarded by " << forwarded_from << " via "
                             << server_->Name() << " -> deleted locally: " << Outcome(r.status));
  }
  return r;
}

RpcReply ClusterNode::HandleHeartbeat(const std::string& /*from_node_id*/) {
  RpcReply r;
  r.served_by = opts_.node_id;
  return r;
}

Status ClusterNode::HandleInfo(NodeInfo* out) {
  *out = Info();
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------------

NodeInfo ClusterNode::Info() const {
  NodeInfo info;
  info.node_id = opts_.node_id;
  info.virtual_nodes = static_cast<uint32_t>(opts_.virtual_nodes);
  {
    std::shared_lock<std::shared_mutex> lock(members_mu_);
    const auto now = std::chrono::steady_clock::now();
    for (const auto& [id, m] : members_) {
      MemberInfo mi;
      mi.node_id = id;
      mi.address = m.address;
      mi.is_self = (id == opts_.node_id);
      if (mi.is_self) {
        mi.state = "SELF";
      } else {
        mi.state = m.state == PeerState::kUp ? "UP" : m.state == PeerState::kDown ? "DOWN" : "UNKNOWN";
        if (m.heard) {
          mi.ms_since_heartbeat =
              std::chrono::duration_cast<std::chrono::milliseconds>(now - m.last_ok).count();
        }
      }
      info.members.push_back(std::move(mi));
    }
  }
  info.client_requests = client_requests_.load(std::memory_order_relaxed);
  info.served_locally = served_locally_.load(std::memory_order_relaxed);
  info.forwarded_out = forwarded_out_.load(std::memory_order_relaxed);
  info.received_forwarded = received_forwarded_.load(std::memory_order_relaxed);
  info.forward_retries = forward_retries_.load(std::memory_order_relaxed);
  info.forward_failures = forward_failures_.load(std::memory_order_relaxed);
  info.memtable_keys = db_.ApproxMemTableKeys();
  info.sstables = db_.SSTableCount();
  info.cache_hits = db_.CacheHits();
  info.cache_misses = db_.CacheMisses();
  return info;
}

void ClusterNode::RecordHeartbeat(const std::string& peer_id, bool ok) {
  PeerState before = PeerState::kUnknown;
  PeerState after = PeerState::kUnknown;
  {
    std::unique_lock<std::shared_mutex> lock(members_mu_);
    auto it = members_.find(peer_id);
    if (it == members_.end()) return;
    Member& m = it->second;
    before = m.state;
    if (ok) {
      m.consecutive_failures = 0;
      m.heard = true;
      m.last_ok = std::chrono::steady_clock::now();
      m.state = PeerState::kUp;
    } else if (++m.consecutive_failures >= opts_.heartbeat_failures_to_mark_down) {
      m.state = PeerState::kDown;
    }
    after = m.state;
  }
  if (before != after) {
    if (after == PeerState::kUp) {
      LOG_SUCCESS(tag_, "peer " << peer_id << " is UP");
    } else if (after == PeerState::kDown) {
      LOG_ERROR(tag_, "peer " << peer_id << " is DOWN (missed " << opts_.heartbeat_failures_to_mark_down
                              << " heartbeats) -- keys it owns are unavailable until it returns");
    }
  }
}

void ClusterNode::HeartbeatLoop() {
  const auto hb_timeout = std::min(opts_.rpc_timeout, std::chrono::milliseconds(500));
  std::unique_lock<std::mutex> lk(hb_mu_);
  while (!stop_hb_.load()) {
    lk.unlock();
    std::vector<std::pair<std::string, std::string>> peers;
    {
      std::shared_lock<std::shared_mutex> lock(members_mu_);
      for (const auto& [id, m] : members_) {
        if (id != opts_.node_id && !m.address.empty()) peers.emplace_back(id, m.address);
      }
    }
    for (const auto& [id, addr] : peers) {
      if (stop_hb_.load()) break;
      RpcReply r = client_->Heartbeat(addr, opts_.node_id, hb_timeout);
      RecordHeartbeat(id, r.status.ok());
    }
    lk.lock();
    hb_cv_.wait_for(lk, opts_.heartbeat_interval, [this] { return stop_hb_.load(); });
  }
}

}  // namespace engine
