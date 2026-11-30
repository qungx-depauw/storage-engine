#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <string>

#include "cluster/cluster_rpc.h"

// Only compiled when CMake found gRPC + protobuf (ENGINE_HAVE_GRPC). The
// pimpl structs keep the generated protobuf/gRPC headers out of this header.
namespace engine {

// gRPC implementation of the cluster RPC layer -- the transport the proposal
// specifies. Same interfaces and semantics as the TCP fallback
// (tcp_transport.h); the service definition is proto/cluster.proto.

class GrpcClientTransport : public ClusterClientTransport {
 public:
  GrpcClientTransport();
  ~GrpcClientTransport() override;

  std::string Name() const override { return "gRPC"; }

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
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

class GrpcServerTransport : public ClusterServerTransport {
 public:
  GrpcServerTransport();
  ~GrpcServerTransport() override;

  std::string Name() const override { return "gRPC"; }
  Status Start(const std::string& listen_addr, ClusterRpcHandler* handler) override;
  void Stop() override;
  uint16_t port() const override { return port_; }

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
  uint16_t port_ = 0;
};

}  // namespace engine
