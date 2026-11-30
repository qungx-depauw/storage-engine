#pragma once

#include <atomic>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "cluster/cluster_rpc.h"

namespace engine {

// Plain-TCP implementation of the cluster RPC layer: the fallback transport
// behind the same interfaces as the gRPC one (grpc_transport.h). It exists so
// the cluster can run -- and be tested end to end with real sockets between
// real nodes -- on a machine that has no gRPC toolchain installed. Wire
// format: cluster/wire.h. Length-prefixed frames over persistent connections.

// Client side. Keeps a small pool of idle connections per peer so thousands
// of RPCs reuse sockets instead of paying a TCP handshake each (and so a
// benchmark doesn't exhaust ephemeral ports). A pooled connection that has
// gone stale (peer restarted) is detected on first use and transparently
// replaced by a fresh one; a failure on a *fresh* connection is a real
// failure and is returned as Status::NetworkError for the caller to retry.
class TcpClientTransport : public ClusterClientTransport {
 public:
  TcpClientTransport() = default;
  ~TcpClientTransport() override;

  std::string Name() const override { return "TCP"; }

  RpcReply Put(const std::string& addr, const std::string& key, const std::string& value,
               const std::string& forwarded_from, std::chrono::milliseconds timeout) override;
  RpcReply Get(const std::string& addr, const std::string& key, const std::string& forwarded_from,
               std::chrono::milliseconds timeout) override;
  RpcReply Delete(const std::string& addr, const std::string& key, const std::string& forwarded_from,
                  std::chrono::milliseconds timeout) override;
  RpcReply Heartbeat(const std::string& addr, const std::string& from_node_id,
                     std::chrono::milliseconds timeout) override;
  Status Info(const std::string& addr, NodeInfo* out, std::chrono::milliseconds timeout) override;

 private:
  struct Pool {
    std::mutex mu;
    std::vector<int> idle;
  };

  std::shared_ptr<Pool> PoolFor(const std::string& addr);
  Status RoundTrip(const std::string& addr, const std::string& request_payload,
                   std::chrono::milliseconds timeout, std::string* response_payload);

  std::mutex pools_mu_;
  std::map<std::string, std::shared_ptr<Pool>> pools_;
};

// Server side: one accept thread plus one thread per connection (connections
// are long-lived and few -- one per client thread per peer -- so
// thread-per-connection is simple and never starves: a forwarded request
// always gets its own thread on the owning node).
class TcpServerTransport : public ClusterServerTransport {
 public:
  TcpServerTransport() = default;
  ~TcpServerTransport() override { Stop(); }

  std::string Name() const override { return "TCP"; }
  Status Start(const std::string& listen_addr, ClusterRpcHandler* handler) override;
  void Stop() override;
  uint16_t port() const override { return port_; }

 private:
  struct Conn {
    int fd = -1;
    std::thread th;
    std::atomic<bool> done{false};
  };

  void AcceptLoop();
  void Serve(Conn* c);
  void ReapFinishedLocked();

  int listen_fd_ = -1;
  uint16_t port_ = 0;
  ClusterRpcHandler* handler_ = nullptr;
  std::atomic<bool> stop_{true};  // true == not running
  std::thread accept_thread_;
  std::mutex conns_mu_;
  std::list<std::unique_ptr<Conn>> conns_;
};

}  // namespace engine
