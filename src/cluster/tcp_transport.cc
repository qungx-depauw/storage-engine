#include "cluster/tcp_transport.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "cluster/wire.h"
#include "common/logger.h"

namespace engine {

namespace {

constexpr const char* kTag = "TcpTransport";

constexpr uint8_t kMethodPut = 1;
constexpr uint8_t kMethodGet = 2;
constexpr uint8_t kMethodDelete = 3;
constexpr uint8_t kMethodHeartbeat = 4;
constexpr uint8_t kMethodInfo = 5;

constexpr uint32_t kMaxFrameBytes = 64u * 1024 * 1024;  // sanity cap on a single frame
constexpr size_t kMaxIdlePerPeer = 64;

#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;  // Linux: don't SIGPIPE on a closed peer
#else
constexpr int kSendFlags = 0;  // macOS: handled per-socket via SO_NOSIGPIPE
#endif

void ConfigureSocket(int fd) {
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
#ifdef SO_NOSIGPIPE
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
}

void SetIoTimeouts(int fd, std::chrono::milliseconds timeout) {
  timeval tv{};
  tv.tv_sec = static_cast<time_t>(timeout.count() / 1000);
  tv.tv_usec = static_cast<suseconds_t>((timeout.count() % 1000) * 1000);
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

bool SendAll(int fd, const char* data, size_t len) {
  while (len > 0) {
    ssize_t n = ::send(fd, data, len, kSendFlags);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    data += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

bool RecvAll(int fd, char* data, size_t len) {
  while (len > 0) {
    ssize_t n = ::recv(fd, data, len, 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;  // includes EAGAIN/EWOULDBLOCK from SO_RCVTIMEO
    }
    if (n == 0) return false;  // peer closed
    data += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

bool SendFrame(int fd, const std::string& payload) {
  std::string frame;
  frame.reserve(4 + payload.size());
  uint32_t len = static_cast<uint32_t>(payload.size());
  for (int i = 3; i >= 0; --i) frame.push_back(static_cast<char>((len >> (8 * i)) & 0xff));
  frame.append(payload);
  return SendAll(fd, frame.data(), frame.size());
}

bool RecvFrame(int fd, std::string* payload) {
  unsigned char hdr[4];
  if (!RecvAll(fd, reinterpret_cast<char*>(hdr), 4)) return false;
  uint32_t len = (static_cast<uint32_t>(hdr[0]) << 24) | (static_cast<uint32_t>(hdr[1]) << 16) |
                 (static_cast<uint32_t>(hdr[2]) << 8) | static_cast<uint32_t>(hdr[3]);
  if (len == 0 || len > kMaxFrameBytes) return false;
  payload->resize(len);
  return RecvAll(fd, payload->data(), len);
}

bool ResolveIPv4(const std::string& host, uint16_t port, sockaddr_in* out, std::string* err) {
  std::memset(out, 0, sizeof(*out));
  out->sin_family = AF_INET;
  out->sin_port = htons(port);
  if (inet_pton(AF_INET, host.c_str(), &out->sin_addr) == 1) return true;
  addrinfo hints{};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  int rc = getaddrinfo(host.c_str(), nullptr, &hints, &res);
  if (rc != 0 || res == nullptr) {
    *err = std::string("cannot resolve '") + host + "': " + gai_strerror(rc);
    return false;
  }
  out->sin_addr = reinterpret_cast<sockaddr_in*>(res->ai_addr)->sin_addr;
  freeaddrinfo(res);
  return true;
}

// Connects with a timeout (non-blocking connect + poll) so an unreachable
// host fails in `timeout`, not in the kernel's minutes-long default.
int ConnectTo(const std::string& host, uint16_t port, std::chrono::milliseconds timeout, std::string* err) {
  sockaddr_in addr{};
  if (!ResolveIPv4(host, port, &addr, err)) return -1;
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    *err = std::string("socket: ") + std::strerror(errno);
    return -1;
  }
  ConfigureSocket(fd);
  int flags = fcntl(fd, F_GETFL, 0);
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
  if (rc < 0 && errno != EINPROGRESS) {
    *err = std::strerror(errno);
    ::close(fd);
    return -1;
  }
  if (rc < 0) {
    pollfd p{fd, POLLOUT, 0};
    int pr;
    do {
      pr = ::poll(&p, 1, static_cast<int>(timeout.count()));
    } while (pr < 0 && errno == EINTR);
    if (pr <= 0) {
      *err = (pr == 0) ? "connect timed out" : std::strerror(errno);
      ::close(fd);
      return -1;
    }
    int so_err = 0;
    socklen_t so_len = sizeof(so_err);
    getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &so_len);
    if (so_err != 0) {
      *err = std::strerror(so_err);
      ::close(fd);
      return -1;
    }
  }
  fcntl(fd, F_SETFL, flags);  // back to blocking; I/O deadlines come from SO_RCVTIMEO/SO_SNDTIMEO
  return fd;
}

// Response payload = [u8 code][str message][str served_by][body...]. On
// success `*body_offset` is where the method-specific body starts.
bool ParseResponse(const std::string& payload, RpcReply* reply, size_t* body_offset) {
  WireReader r(payload.data(), payload.size());
  uint8_t code = 0;
  std::string message;
  std::string served_by;
  if (!r.U8(&code) || !r.Str(&message) || !r.Str(&served_by)) return false;
  if (code > static_cast<uint8_t>(Status::Code::kNetworkError)) code = static_cast<uint8_t>(Status::Code::kIOError);
  reply->status = Status(static_cast<Status::Code>(code), std::move(message));
  reply->served_by = std::move(served_by);
  *body_offset = payload.size() - r.remaining();
  return true;
}

}  // namespace

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

TcpClientTransport::~TcpClientTransport() {
  std::lock_guard<std::mutex> lock(pools_mu_);
  for (auto& [addr, pool] : pools_) {
    std::lock_guard<std::mutex> pl(pool->mu);
    for (int fd : pool->idle) ::close(fd);
    pool->idle.clear();
  }
}

std::shared_ptr<TcpClientTransport::Pool> TcpClientTransport::PoolFor(const std::string& addr) {
  std::lock_guard<std::mutex> lock(pools_mu_);
  auto& slot = pools_[addr];
  if (!slot) slot = std::make_shared<Pool>();
  return slot;
}

Status TcpClientTransport::RoundTrip(const std::string& addr, const std::string& request_payload,
                                     std::chrono::milliseconds timeout, std::string* response_payload) {
  std::string host;
  uint16_t port = 0;
  if (!ParseHostPort(addr, &host, &port)) return Status::InvalidArgument("bad node address '" + addr + "'");
  std::shared_ptr<Pool> pool = PoolFor(addr);

  std::string last_err = "unknown error";
  for (int attempt = 0; attempt < 2; ++attempt) {
    int fd = -1;
    bool pooled = false;
    if (attempt == 0) {
      std::lock_guard<std::mutex> lock(pool->mu);
      if (!pool->idle.empty()) {
        fd = pool->idle.back();
        pool->idle.pop_back();
        pooled = true;
      }
    }
    if (fd < 0) {
      std::string err;
      fd = ConnectTo(host, port, timeout, &err);
      if (fd < 0) return Status::NetworkError("connect to " + addr + " failed: " + err);
    }
    SetIoTimeouts(fd, timeout);
    if (SendFrame(fd, request_payload) && RecvFrame(fd, response_payload)) {
      std::lock_guard<std::mutex> lock(pool->mu);
      if (pool->idle.size() < kMaxIdlePerPeer) {
        pool->idle.push_back(fd);
      } else {
        ::close(fd);
      }
      return Status::OK();
    }
    last_err = std::strerror(errno);
    ::close(fd);
    // A pooled connection may simply have gone stale (peer restarted or
    // closed it): retry once on a brand-new connection before reporting the
    // peer as unreachable. A failure on a fresh connection is a real one.
    if (!pooled) break;
  }
  return Status::NetworkError("rpc to " + addr + " failed: " + last_err);
}

namespace {

RpcReply NetworkFailure(Status s) {
  RpcReply r;
  r.status = std::move(s);
  return r;
}

}  // namespace

RpcReply TcpClientTransport::Put(const std::string& addr, const std::string& key, const std::string& value,
                                 const std::string& forwarded_from, std::chrono::milliseconds timeout) {
  WireWriter w;
  w.U8(kMethodPut);
  w.Str(key);
  w.Str(value);
  w.Str(forwarded_from);
  std::string resp;
  Status s = RoundTrip(addr, w.data(), timeout, &resp);
  if (!s.ok()) return NetworkFailure(std::move(s));
  RpcReply reply;
  size_t off = 0;
  if (!ParseResponse(resp, &reply, &off)) return NetworkFailure(Status::NetworkError("malformed reply from " + addr));
  return reply;
}

RpcReply TcpClientTransport::Get(const std::string& addr, const std::string& key,
                                 const std::string& forwarded_from, std::chrono::milliseconds timeout) {
  WireWriter w;
  w.U8(kMethodGet);
  w.Str(key);
  w.Str(forwarded_from);
  std::string resp;
  Status s = RoundTrip(addr, w.data(), timeout, &resp);
  if (!s.ok()) return NetworkFailure(std::move(s));
  RpcReply reply;
  size_t off = 0;
  if (!ParseResponse(resp, &reply, &off)) return NetworkFailure(Status::NetworkError("malformed reply from " + addr));
  if (reply.status.ok()) {
    WireReader r(resp.data() + off, resp.size() - off);
    if (!r.Str(&reply.value)) return NetworkFailure(Status::NetworkError("malformed GET body from " + addr));
  }
  return reply;
}

RpcReply TcpClientTransport::Delete(const std::string& addr, const std::string& key,
                                    const std::string& forwarded_from, std::chrono::milliseconds timeout) {
  WireWriter w;
  w.U8(kMethodDelete);
  w.Str(key);
  w.Str(forwarded_from);
  std::string resp;
  Status s = RoundTrip(addr, w.data(), timeout, &resp);
  if (!s.ok()) return NetworkFailure(std::move(s));
  RpcReply reply;
  size_t off = 0;
  if (!ParseResponse(resp, &reply, &off)) return NetworkFailure(Status::NetworkError("malformed reply from " + addr));
  return reply;
}

RpcReply TcpClientTransport::Heartbeat(const std::string& addr, const std::string& from_node_id,
                                       std::chrono::milliseconds timeout) {
  WireWriter w;
  w.U8(kMethodHeartbeat);
  w.Str(from_node_id);
  std::string resp;
  Status s = RoundTrip(addr, w.data(), timeout, &resp);
  if (!s.ok()) return NetworkFailure(std::move(s));
  RpcReply reply;
  size_t off = 0;
  if (!ParseResponse(resp, &reply, &off)) return NetworkFailure(Status::NetworkError("malformed reply from " + addr));
  return reply;
}

Status TcpClientTransport::Info(const std::string& addr, NodeInfo* out, std::chrono::milliseconds timeout) {
  WireWriter w;
  w.U8(kMethodInfo);
  std::string resp;
  Status s = RoundTrip(addr, w.data(), timeout, &resp);
  if (!s.ok()) return s;
  RpcReply reply;
  size_t off = 0;
  if (!ParseResponse(resp, &reply, &off)) return Status::NetworkError("malformed reply from " + addr);
  if (!reply.status.ok()) return reply.status;
  WireReader r(resp.data() + off, resp.size() - off);
  if (!DecodeNodeInfo(&r, out)) return Status::NetworkError("malformed INFO body from " + addr);
  return Status::OK();
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

Status TcpServerTransport::Start(const std::string& listen_addr, ClusterRpcHandler* handler) {
  if (!stop_.load()) return Status::InvalidArgument("TCP server already running");
  std::string host;
  uint16_t port = 0;
  if (!ParseHostPort(listen_addr, &host, &port)) {
    return Status::InvalidArgument("bad listen address '" + listen_addr + "' (expected host:port)");
  }
  sockaddr_in addr{};
  std::string err;
  if (!ResolveIPv4(host, port, &addr, &err)) return Status::InvalidArgument(err);

  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return Status::IOError(std::string("socket: ") + std::strerror(errno));
  int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
    std::string msg = std::string("bind ") + listen_addr + ": " + std::strerror(errno);
    ::close(fd);
    return Status::IOError(msg);
  }
  if (::listen(fd, 256) < 0) {
    std::string msg = std::string("listen: ") + std::strerror(errno);
    ::close(fd);
    return Status::IOError(msg);
  }
  sockaddr_in bound{};
  socklen_t bound_len = sizeof(bound);
  getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &bound_len);
  port_ = ntohs(bound.sin_port);

  listen_fd_ = fd;
  handler_ = handler;
  stop_.store(false);
  accept_thread_ = std::thread([this] { AcceptLoop(); });
  return Status::OK();
}

void TcpServerTransport::Stop() {
  if (stop_.exchange(true)) return;  // never started, or already stopped
  if (accept_thread_.joinable()) accept_thread_.join();
  if (listen_fd_ >= 0) {
    ::close(listen_fd_);
    listen_fd_ = -1;
  }
  std::lock_guard<std::mutex> lock(conns_mu_);
  // shutdown() wakes any thread blocked in recv(); only after every thread is
  // joined do we close the fds, so no fd number is ever reused under a thread.
  for (auto& c : conns_) ::shutdown(c->fd, SHUT_RDWR);
  for (auto& c : conns_) {
    if (c->th.joinable()) c->th.join();
    ::close(c->fd);
  }
  conns_.clear();
}

void TcpServerTransport::ReapFinishedLocked() {
  for (auto it = conns_.begin(); it != conns_.end();) {
    if ((*it)->done.load()) {
      if ((*it)->th.joinable()) (*it)->th.join();
      ::close((*it)->fd);
      it = conns_.erase(it);
    } else {
      ++it;
    }
  }
}

void TcpServerTransport::AcceptLoop() {
  while (!stop_.load()) {
    pollfd p{listen_fd_, POLLIN, 0};
    int pr = ::poll(&p, 1, 100);
    if (pr < 0) {
      if (errno == EINTR) continue;
      LOG_ERROR(kTag, "poll on listen socket failed: " << std::strerror(errno));
      break;
    }
    if (pr == 0) {
      std::lock_guard<std::mutex> lock(conns_mu_);
      ReapFinishedLocked();
      continue;
    }
    int fd = ::accept(listen_fd_, nullptr, nullptr);
    if (fd < 0) continue;
    ConfigureSocket(fd);
    auto conn = std::make_unique<Conn>();
    conn->fd = fd;
    Conn* raw = conn.get();
    std::lock_guard<std::mutex> lock(conns_mu_);
    ReapFinishedLocked();
    conns_.push_back(std::move(conn));
    raw->th = std::thread([this, raw] { Serve(raw); });
  }
}

void TcpServerTransport::Serve(Conn* c) {
  const int fd = c->fd;
  while (!stop_.load()) {
    // Wake up periodically so an idle connection notices Stop().
    pollfd p{fd, POLLIN, 0};
    int pr = ::poll(&p, 1, 200);
    if (pr < 0) {
      if (errno == EINTR) continue;
      break;
    }
    if (pr == 0) continue;

    std::string payload;
    if (!RecvFrame(fd, &payload)) break;  // peer closed, error, or malformed frame

    WireReader r(payload.data(), payload.size());
    uint8_t method = 0;
    RpcReply reply;
    WireWriter body;
    bool bad_request = !r.U8(&method);

    if (!bad_request) {
      switch (method) {
        case kMethodPut: {
          std::string key, value, from;
          if (!r.Str(&key) || !r.Str(&value) || !r.Str(&from)) {
            bad_request = true;
            break;
          }
          reply = handler_->HandlePut(key, value, from);
          break;
        }
        case kMethodGet: {
          std::string key, from;
          if (!r.Str(&key) || !r.Str(&from)) {
            bad_request = true;
            break;
          }
          reply = handler_->HandleGet(key, from);
          if (reply.status.ok()) body.Str(reply.value);
          break;
        }
        case kMethodDelete: {
          std::string key, from;
          if (!r.Str(&key) || !r.Str(&from)) {
            bad_request = true;
            break;
          }
          reply = handler_->HandleDelete(key, from);
          break;
        }
        case kMethodHeartbeat: {
          std::string from;
          if (!r.Str(&from)) {
            bad_request = true;
            break;
          }
          reply = handler_->HandleHeartbeat(from);
          break;
        }
        case kMethodInfo: {
          NodeInfo info;
          reply.status = handler_->HandleInfo(&info);
          if (reply.status.ok()) EncodeNodeInfo(&body, info);
          break;
        }
        default:
          bad_request = true;
      }
    }
    if (bad_request) {
      reply = RpcReply{};
      reply.status = Status::InvalidArgument("malformed or unknown request");
      body = WireWriter{};
    }

    WireWriter w;
    w.U8(static_cast<uint8_t>(reply.status.code()));
    w.Str(reply.status.message());
    w.Str(reply.served_by);
    std::string out = w.Take();
    out.append(body.data());
    if (!SendFrame(fd, out)) break;
  }
  ::shutdown(fd, SHUT_RDWR);  // peer sees EOF now; the fd is closed by whoever joins this thread
  c->done.store(true);
}

}  // namespace engine
