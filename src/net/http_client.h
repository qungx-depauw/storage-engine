#pragma once

#include <cstdint>
#include <map>
#include <string>

#include "common/status.h"

namespace engine {

struct HttpRequest {
  std::string method;  // "PUT", "GET", "DELETE", "HEAD"
  std::string host;
  uint16_t port = 80;
  std::string path;  // e.g. "/bucket/key", already URI-encoded by the caller
  std::map<std::string, std::string> headers;
  std::string body;
};

struct HttpResponse {
  int status_code = 0;
  std::map<std::string, std::string> headers;  // lower-cased keys
  std::string body;
};

// Minimal synchronous HTTP/1.1 client over a plain TCP socket. No TLS, no
// libcurl, no third-party HTTP library -- just enough to talk to a local
// MinIO endpoint (http://localhost:9000) with the handful of verbs
// MinioObjectStore needs. One connection per request (always sends
// "Connection: close") to keep the implementation small and to avoid
// keep-alive/pipelining bugs under retries.
//
// Returns a NetworkError Status for anything that fails before we have a
// parsed HTTP response (DNS/connect/send/recv failure, malformed response) --
// that's what lets RetryingObjectStore's backoff+jitter loop (util/backoff.h)
// decide to retry. A well-formed HTTP response with a non-2xx status code is
// NOT a NetworkError: it's returned as Status::OK() with the status code and
// body set on `out_resp` so the caller (MinioObjectStore) can turn e.g. a 404
// into Status::NotFound() instead of retrying forever.
class HttpClient {
 public:
  static Status Send(const HttpRequest& req, HttpResponse* out_resp);
};

}  // namespace engine
