#include "cluster/transport_factory.h"

#include "cluster/tcp_transport.h"

#ifdef ENGINE_HAVE_GRPC
#include "cluster/grpc_transport.h"
#endif

namespace engine {

namespace {

[[maybe_unused]] const char* kNotCompiledMessage =
    "this build has no gRPC support (CMake did not find gRPC + protobuf). Install them "
    "(macOS: `brew install grpc protobuf`), re-run cmake with -DCMAKE_PREFIX_PATH=$(brew --prefix), "
    "or use --transport tcp";

}  // namespace

bool GrpcAvailable() {
#ifdef ENGINE_HAVE_GRPC
  return true;
#else
  return false;
#endif
}

std::vector<std::string> AvailableTransports() {
  std::vector<std::string> names;
  if (GrpcAvailable()) names.push_back("grpc");
  names.push_back("tcp");
  return names;
}

std::unique_ptr<ClusterServerTransport> MakeServerTransport(const std::string& kind, std::string* error) {
  if (kind == "tcp") return std::make_unique<TcpServerTransport>();
  if (kind == "grpc") {
#ifdef ENGINE_HAVE_GRPC
    return std::make_unique<GrpcServerTransport>();
#else
    if (error) *error = kNotCompiledMessage;
    return nullptr;
#endif
  }
  if (error) *error = "unknown transport '" + kind + "' (expected 'grpc' or 'tcp')";
  return nullptr;
}

std::shared_ptr<ClusterClientTransport> MakeClientTransport(const std::string& kind, std::string* error) {
  if (kind == "tcp") return std::make_shared<TcpClientTransport>();
  if (kind == "grpc") {
#ifdef ENGINE_HAVE_GRPC
    return std::make_shared<GrpcClientTransport>();
#else
    if (error) *error = kNotCompiledMessage;
    return nullptr;
#endif
  }
  if (error) *error = "unknown transport '" + kind + "' (expected 'grpc' or 'tcp')";
  return nullptr;
}

}  // namespace engine
