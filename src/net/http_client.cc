#include "net/http_client.h"

#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <sstream>

namespace engine {

namespace {

std::string ToLower(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return std::tolower(c); });
  return s;
}

std::string Trim(const std::string& s) {
  size_t start = s.find_first_not_of(" \t\r\n");
  if (start == std::string::npos) return "";
  size_t end = s.find_last_not_of(" \t\r\n");
  return s.substr(start, end - start + 1);
}

// Connects to host:port, returning a connected fd or -1 on failure. Tries
// every address getaddrinfo resolves (IPv4 and IPv6) rather than just the
// first, since "localhost" can resolve to ::1 before 127.0.0.1 on some
// systems and we don't want a spurious failure just because MinIO is only
// listening on the v4 loopback.
int ConnectTo(const std::string& host, uint16_t port) {
  struct addrinfo hints {};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo* res = nullptr;
  std::string port_str = std::to_string(port);
  if (getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0 || res == nullptr) {
    return -1;
  }
  int fd = -1;
  for (struct addrinfo* p = res; p != nullptr; p = p->ai_next) {
    fd = ::socket(p->ai_family, p->ai_socktype, p->ai_protocol);
    if (fd < 0) continue;
    if (::connect(fd, p->ai_addr, p->ai_addrlen) == 0) break;
    ::close(fd);
    fd = -1;
  }
  freeaddrinfo(res);
  return fd;
}

bool SendAll(int fd, const std::string& data) {
  size_t sent = 0;
  while (sent < data.size()) {
    ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, 0);
    if (n <= 0) return false;
    sent += static_cast<size_t>(n);
  }
  return true;
}

// Reads from fd until `terminator` has been seen in the accumulated buffer,
// or the connection closes / an error occurs. Returns false on failure.
bool RecvUntil(int fd, const std::string& terminator, std::string* buf) {
  char chunk[4096];
  while (buf->find(terminator) == std::string::npos) {
    ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
    if (n < 0) return false;
    if (n == 0) return false;  // closed before terminator seen
    buf->append(chunk, static_cast<size_t>(n));
  }
  return true;
}

bool RecvExactly(int fd, size_t want, std::string* buf) {
  char chunk[4096];
  while (buf->size() < want) {
    ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
    if (n < 0) return false;
    if (n == 0) return buf->size() >= want;  // tolerate EOF right at the boundary
    buf->append(chunk, static_cast<size_t>(n));
  }
  return true;
}

// Reads chunked-transfer-encoded data already partially present in `body`
// (anything read past the header terminator) off `fd`, decoding into
// `out_decoded`. Minimal implementation: no trailers, no chunk extensions
// beyond ';' stripping.
bool DecodeChunked(int fd, std::string carry, std::string* out_decoded) {
  for (;;) {
    size_t line_end = carry.find("\r\n");
    while (line_end == std::string::npos) {
      char chunk[1024];
      ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
      if (n <= 0) return false;
      carry.append(chunk, static_cast<size_t>(n));
      line_end = carry.find("\r\n");
    }
    std::string size_line = carry.substr(0, line_end);
    size_t semi = size_line.find(';');
    if (semi != std::string::npos) size_line = size_line.substr(0, semi);
    unsigned long chunk_size = std::strtoul(size_line.c_str(), nullptr, 16);
    carry.erase(0, line_end + 2);

    if (chunk_size == 0) return true;  // final chunk; ignore any trailers

    while (carry.size() < chunk_size + 2) {  // +2 for the trailing CRLF
      char chunk[4096];
      ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
      if (n <= 0) return false;
      carry.append(chunk, static_cast<size_t>(n));
    }
    out_decoded->append(carry, 0, chunk_size);
    carry.erase(0, chunk_size + 2);
  }
}

}  // namespace

Status HttpClient::Send(const HttpRequest& req, HttpResponse* out_resp) {
  int fd = ConnectTo(req.host, req.port);
  if (fd < 0) {
    return Status::NetworkError("failed to connect to " + req.host + ":" + std::to_string(req.port));
  }

  std::ostringstream request;
  request << req.method << " " << req.path << " HTTP/1.1\r\n";
  request << "Host: " << req.host << ":" << req.port << "\r\n";
  request << "Connection: close\r\n";
  if (!req.body.empty() || req.method == "PUT" || req.method == "POST") {
    request << "Content-Length: " << req.body.size() << "\r\n";
  }
  for (const auto& [k, v] : req.headers) {
    request << k << ": " << v << "\r\n";
  }
  request << "\r\n";
  request << req.body;

  if (!SendAll(fd, request.str())) {
    ::close(fd);
    return Status::NetworkError("failed sending request to " + req.host);
  }

  std::string buf;
  if (!RecvUntil(fd, "\r\n\r\n", &buf)) {
    ::close(fd);
    return Status::NetworkError("connection closed before response headers from " + req.host);
  }

  size_t header_end = buf.find("\r\n\r\n");
  std::string header_block = buf.substr(0, header_end);
  std::string leftover_body = buf.substr(header_end + 4);

  std::istringstream header_stream(header_block);
  std::string status_line;
  std::getline(header_stream, status_line);
  // "HTTP/1.1 200 OK\r" -- strip trailing \r.
  if (!status_line.empty() && status_line.back() == '\r') status_line.pop_back();
  {
    std::istringstream sl(status_line);
    std::string http_version;
    sl >> http_version >> out_resp->status_code;
  }
  if (out_resp->status_code == 0) {
    ::close(fd);
    return Status::NetworkError("malformed HTTP status line from " + req.host + ": '" + status_line + "'");
  }

  std::string line;
  while (std::getline(header_stream, line)) {
    if (!line.empty() && line.back() == '\r') line.pop_back();
    if (line.empty()) continue;
    size_t colon = line.find(':');
    if (colon == std::string::npos) continue;
    out_resp->headers[ToLower(Trim(line.substr(0, colon)))] = Trim(line.substr(colon + 1));
  }

  auto te_it = out_resp->headers.find("transfer-encoding");
  bool chunked = te_it != out_resp->headers.end() && ToLower(te_it->second).find("chunked") != std::string::npos;

  if (chunked) {
    std::string decoded;
    if (!DecodeChunked(fd, std::move(leftover_body), &decoded)) {
      ::close(fd);
      return Status::NetworkError("failed decoding chunked response body from " + req.host);
    }
    out_resp->body = std::move(decoded);
  } else {
    auto cl_it = out_resp->headers.find("content-length");
    if (cl_it != out_resp->headers.end()) {
      size_t want = static_cast<size_t>(std::strtoul(cl_it->second.c_str(), nullptr, 10));
      std::string body_buf = std::move(leftover_body);
      if (!RecvExactly(fd, want, &body_buf)) {
        ::close(fd);
        return Status::NetworkError("connection closed before full body received from " + req.host);
      }
      out_resp->body = body_buf.substr(0, want);
    } else if (req.method != "HEAD" && out_resp->status_code != 204) {
      // No Content-Length and not chunked: read until the server closes.
      std::string body_buf = std::move(leftover_body);
      char chunk[4096];
      for (;;) {
        ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
        if (n <= 0) break;
        body_buf.append(chunk, static_cast<size_t>(n));
      }
      out_resp->body = std::move(body_buf);
    }
  }

  ::close(fd);
  return Status::OK();
}

}  // namespace engine
