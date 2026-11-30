#include "cluster/grpc_transport.h"

#include <grpcpp/grpcpp.h>

#include <cstdlib>

#include "cluster.grpc.pb.h"
#include "cluster.pb.h"

namespace engine {

namespace {

// gRPC's own logging is chatty about expected events (a peer going down
// prints connect errors); the cluster layer already logs those in its own,
// readable words. Overridable: set GRPC_VERBOSITY=ERROR to see gRPC's side.
void QuietGrpcLogs() { ::setenv("GRPC_VERBOSITY", "NONE", /*overwrite=*/0); }

Status::Code ClampCode(int code) {
  if (code < 0 || code > static_cast<int>(Status::Code::kNetworkError)) return Status::Code::kIOError;
  return static_cast<Status::Code>(code);
}

Status ToNetworkError(const grpc::Status& s, const std::string& addr) {
  return Status::NetworkError("gRPC call to " + addr + " failed (" + std::to_string(static_cast<int>(s.error_code())) +
                              "): " + s.error_message());
}

RpcReply FailureReply(Status s) {
  RpcReply r;
  r.status = std::move(s);
  return r;
}

RpcReply FromOpReply(const cluster::OpReply& rep) {
  RpcReply out;
  out.status = Status(ClampCode(rep.code()), rep.message());
  out.value = rep.value();
  out.served_by = rep.served_by();
  return out;
}

void ToOpReply(const RpcReply& in, cluster::OpReply* rep) {
  rep->set_code(static_cast<int>(in.status.code()));
  rep->set_message(in.status.message());
  rep->set_value(in.value);
  rep->set_served_by(in.served_by);
}

void SetDeadline(grpc::ClientContext* ctx, std::chrono::milliseconds timeout) {
  ctx->set_deadline(std::chrono::system_clock::now() + timeout);
}

}  // namespace

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

struct GrpcClientTransport::Impl {
  std::mutex mu;
  std::map<std::string, std::shared_ptr<cluster::ClusterService::Stub>> stubs;

  // One lazily-created channel per peer. A gRPC channel is thread-safe and
  // multiplexes many concurrent calls over one HTTP/2 connection, so every
  // thread shares it.
  std::shared_ptr<cluster::ClusterService::Stub> StubFor(const std::string& addr) {
    std::lock_guard<std::mutex> lock(mu);
    auto& slot = stubs[addr];
    if (!slot) {
      grpc::ChannelArguments args;
      // By default a channel that lost its peer backs off exponentially for up
      // to two minutes before reconnecting, which would make a restarted node
      // look dead long after it is back. Cap the reconnect backoff at 1s.
      args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 200);
      args.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 200);
      args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 1000);
      auto channel = grpc::CreateCustomChannel(addr, grpc::InsecureChannelCredentials(), args);
      slot = cluster::ClusterService::NewStub(channel);
    }
    return slot;
  }
};

GrpcClientTransport::GrpcClientTransport() : impl_(std::make_unique<Impl>()) { QuietGrpcLogs(); }
GrpcClientTransport::~GrpcClientTransport() = default;

RpcReply GrpcClientTransport::Put(const std::string& addr, const std::string& key, const std::string& value,
                                  const std::string& forwarded_from, std::chrono::milliseconds timeout) {
  auto stub = impl_->StubFor(addr);
  cluster::PutRequest req;
  req.set_key(key);
  req.set_value(value);
  req.set_forwarded_from(forwarded_from);
  cluster::OpReply rep;
  grpc::ClientContext ctx;
  SetDeadline(&ctx, timeout);
  grpc::Status st = stub->Put(&ctx, req, &rep);
  if (!st.ok()) return FailureReply(ToNetworkError(st, addr));
  return FromOpReply(rep);
}

RpcReply GrpcClientTransport::Get(const std::string& addr, const std::string& key,
                                  const std::string& forwarded_from, std::chrono::milliseconds timeout) {
  auto stub = impl_->StubFor(addr);
  cluster::GetRequest req;
  req.set_key(key);
  req.set_forwarded_from(forwarded_from);
  cluster::OpReply rep;
  grpc::ClientContext ctx;
  SetDeadline(&ctx, timeout);
  grpc::Status st = stub->Get(&ctx, req, &rep);
  if (!st.ok()) return FailureReply(ToNetworkError(st, addr));
  return FromOpReply(rep);
}

RpcReply GrpcClientTransport::Delete(const std::string& addr, const std::string& key,
                                     const std::string& forwarded_from, std::chrono::milliseconds timeout) {
  auto stub = impl_->StubFor(addr);
  cluster::DeleteRequest req;
  req.set_key(key);
  req.set_forwarded_from(forwarded_from);
  cluster::OpReply rep;
  grpc::ClientContext ctx;
  SetDeadline(&ctx, timeout);
  grpc::Status st = stub->Delete(&ctx, req, &rep);
  if (!st.ok()) return FailureReply(ToNetworkError(st, addr));
  return FromOpReply(rep);
}

RpcReply GrpcClientTransport::Heartbeat(const std::string& addr, const std::string& from_node_id,
                                        std::chrono::milliseconds timeout) {
  auto stub = impl_->StubFor(addr);
  cluster::HeartbeatRequest req;
  req.set_from_node_id(from_node_id);
  cluster::OpReply rep;
  grpc::ClientContext ctx;
  SetDeadline(&ctx, timeout);
  grpc::Status st = stub->Heartbeat(&ctx, req, &rep);
  if (!st.ok()) return FailureReply(ToNetworkError(st, addr));
  return FromOpReply(rep);
}

Status GrpcClientTransport::Info(const std::string& addr, NodeInfo* out, std::chrono::milliseconds timeout) {
  auto stub = impl_->StubFor(addr);
  cluster::InfoRequest req;
  cluster::InfoReply rep;
  grpc::ClientContext ctx;
  SetDeadline(&ctx, timeout);
  grpc::Status st = stub->Info(&ctx, req, &rep);
  if (!st.ok()) return ToNetworkError(st, addr);
  if (rep.code() != 0) return Status(ClampCode(rep.code()), rep.message());

  out->node_id = rep.node_id();
  out->virtual_nodes = rep.virtual_nodes();
  out->members.clear();
  for (const auto& m : rep.members()) {
    MemberInfo mi;
    mi.node_id = m.node_id();
    mi.address = m.address();
    mi.state = m.state();
    mi.ms_since_heartbeat = m.ms_since_heartbeat();
    mi.is_self = m.is_self();
    out->members.push_back(std::move(mi));
  }
  out->client_requests = rep.client_requests();
  out->served_locally = rep.served_locally();
  out->forwarded_out = rep.forwarded_out();
  out->received_forwarded = rep.received_forwarded();
  out->forward_retries = rep.forward_retries();
  out->forward_failures = rep.forward_failures();
  out->memtable_keys = rep.memtable_keys();
  out->sstables = rep.sstables();
  out->cache_hits = rep.cache_hits();
  out->cache_misses = rep.cache_misses();
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

namespace {

// Adapts the generated gRPC service interface onto ClusterRpcHandler.
class ServiceImpl final : public cluster::ClusterService::Service {
 public:
  explicit ServiceImpl(ClusterRpcHandler* handler) : handler_(handler) {}

  grpc::Status Put(grpc::ServerContext*, const cluster::PutRequest* req, cluster::OpReply* rep) override {
    ToOpReply(handler_->HandlePut(req->key(), req->value(), req->forwarded_from()), rep);
    return grpc::Status::OK;
  }
  grpc::Status Get(grpc::ServerContext*, const cluster::GetRequest* req, cluster::OpReply* rep) override {
    ToOpReply(handler_->HandleGet(req->key(), req->forwarded_from()), rep);
    return grpc::Status::OK;
  }
  grpc::Status Delete(grpc::ServerContext*, const cluster::DeleteRequest* req, cluster::OpReply* rep) override {
    ToOpReply(handler_->HandleDelete(req->key(), req->forwarded_from()), rep);
    return grpc::Status::OK;
  }
  grpc::Status Heartbeat(grpc::ServerContext*, const cluster::HeartbeatRequest* req,
                         cluster::OpReply* rep) override {
    ToOpReply(handler_->HandleHeartbeat(req->from_node_id()), rep);
    return grpc::Status::OK;
  }
  grpc::Status Info(grpc::ServerContext*, const cluster::InfoRequest*, cluster::InfoReply* rep) override {
    NodeInfo info;
    Status s = handler_->HandleInfo(&info);
    rep->set_code(static_cast<int>(s.code()));
    rep->set_message(s.message());
    if (!s.ok()) return grpc::Status::OK;
    rep->set_node_id(info.node_id);
    rep->set_virtual_nodes(info.virtual_nodes);
    for (const auto& m : info.members) {
      cluster::Member* pm = rep->add_members();
      pm->set_node_id(m.node_id);
      pm->set_address(m.address);
      pm->set_state(m.state);
      pm->set_ms_since_heartbeat(m.ms_since_heartbeat);
      pm->set_is_self(m.is_self);
    }
    rep->set_client_requests(info.client_requests);
    rep->set_served_locally(info.served_locally);
    rep->set_forwarded_out(info.forwarded_out);
    rep->set_received_forwarded(info.received_forwarded);
    rep->set_forward_retries(info.forward_retries);
    rep->set_forward_failures(info.forward_failures);
    rep->set_memtable_keys(info.memtable_keys);
    rep->set_sstables(info.sstables);
    rep->set_cache_hits(info.cache_hits);
    rep->set_cache_misses(info.cache_misses);
    return grpc::Status::OK;
  }

 private:
  ClusterRpcHandler* handler_;
};

}  // namespace

struct GrpcServerTransport::Impl {
  std::unique_ptr<ServiceImpl> service;
  std::unique_ptr<grpc::Server> server;
};

GrpcServerTransport::GrpcServerTransport() : impl_(std::make_unique<Impl>()) { QuietGrpcLogs(); }
GrpcServerTransport::~GrpcServerTransport() { Stop(); }

Status GrpcServerTransport::Start(const std::string& listen_addr, ClusterRpcHandler* handler) {
  if (impl_->server) return Status::InvalidArgument("gRPC server already running");
  impl_->service = std::make_unique<ServiceImpl>(handler);

  grpc::ServerBuilder builder;
  // gRPC enables SO_REUSEPORT on Linux, which would let a second node
  // silently bind a port a running node already owns; refuse that so
  // "address already in use" is reported like any other server would.
  builder.AddChannelArgument(GRPC_ARG_ALLOW_REUSEPORT, 0);
  int selected_port = 0;
  builder.AddListeningPort(listen_addr, grpc::InsecureServerCredentials(), &selected_port);
  builder.RegisterService(impl_->service.get());
  impl_->server = builder.BuildAndStart();
  if (!impl_->server || selected_port == 0) {
    impl_->server.reset();
    impl_->service.reset();
    return Status::IOError("gRPC server failed to listen on " + listen_addr + " (address in use?)");
  }
  port_ = static_cast<uint16_t>(selected_port);
  return Status::OK();
}

void GrpcServerTransport::Stop() {
  if (!impl_ || !impl_->server) return;
  // Give in-flight calls a moment to finish, then cancel the stragglers.
  impl_->server->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(300));
  impl_->server.reset();
  impl_->service.reset();
}

}  // namespace engine
