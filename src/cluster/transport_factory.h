#pragma once

#include <memory>
#include <string>
#include <vector>

#include "cluster/cluster_rpc.h"

namespace engine {

// Picks a cluster transport by name: "grpc" or "tcp". gRPC is the transport
// the proposal specifies and the one to demo; "tcp" is the plain-socket
// fallback behind the identical interface, for machines where gRPC isn't
// installed. gRPC is compiled in only when CMake finds gRPC + protobuf (see
// the ENGINE_GRPC option in CMakeLists.txt); GrpcAvailable() reports whether
// this build has it.
bool GrpcAvailable();

// Names usable with the factories below on this build, e.g. {"tcp"} or
// {"grpc", "tcp"}.
std::vector<std::string> AvailableTransports();

// Return nullptr and set *error if `kind` is unknown or not compiled in.
std::unique_ptr<ClusterServerTransport> MakeServerTransport(const std::string& kind, std::string* error);
std::shared_ptr<ClusterClientTransport> MakeClientTransport(const std::string& kind, std::string* error);

}  // namespace engine
