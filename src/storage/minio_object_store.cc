#include "storage/minio_object_store.h"

#include <openssl/hmac.h>
#include <openssl/sha.h>

#include <array>
#include <cctype>
#include <ctime>
#include <iomanip>
#include <sstream>

#include "common/logger.h"

namespace engine {

namespace {
constexpr const char* kTag = "MinioObjectStore";
constexpr const char* kService = "s3";
constexpr const char* kAlgorithm = "AWS4-HMAC-SHA256";

std::string ToHex(const unsigned char* data, size_t len) {
  std::ostringstream oss;
  oss << std::hex << std::setfill('0');
  for (size_t i = 0; i < len; ++i) oss << std::setw(2) << static_cast<int>(data[i]);
  return oss.str();
}

std::string Sha256Hex(const std::string& data) {
  unsigned char digest[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const unsigned char*>(data.data()), data.size(), digest);
  return ToHex(digest, SHA256_DIGEST_LENGTH);
}

// Raw (non-hex) HMAC-SHA256, since SigV4's key-derivation chain feeds each
// HMAC's raw digest into the next one rather than its hex string.
std::string HmacRaw(const std::string& key, const std::string& data) {
  unsigned char digest[EVP_MAX_MD_SIZE];
  unsigned int len = 0;
  HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const unsigned char*>(data.data()), data.size(), digest, &len);
  return std::string(reinterpret_cast<char*>(digest), len);
}

std::string HmacHex(const std::string& key, const std::string& data) {
  std::string raw = HmacRaw(key, data);
  return ToHex(reinterpret_cast<const unsigned char*>(raw.data()), raw.size());
}

// Percent-encodes everything except unreserved characters (A-Za-z0-9-_.~),
// per the SigV4 canonical-URI rule. '/' is kept literal by the caller
// joining already-encoded segments, not by this function.
std::string UriEncode(const std::string& s) {
  std::ostringstream oss;
  oss << std::hex << std::uppercase;
  for (unsigned char c : s) {
    if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
      oss << static_cast<char>(c);
    } else {
      oss << '%' << std::setw(2) << std::setfill('0') << static_cast<int>(c);
    }
  }
  return oss.str();
}

std::string CanonicalPath(const std::string& bucket, const std::string& key) {
  std::string path = "/" + UriEncode(bucket);
  if (!key.empty()) path += "/" + UriEncode(key);
  return path;
}

struct Timestamp {
  std::string amz_date;   // YYYYMMDDTHHMMSSZ
  std::string date_stamp;  // YYYYMMDD
};

Timestamp NowUtc() {
  std::time_t t = std::time(nullptr);
  std::tm tm_utc{};
  gmtime_r(&t, &tm_utc);
  char amz[32];
  std::strftime(amz, sizeof(amz), "%Y%m%dT%H%M%SZ", &tm_utc);
  char date[16];
  std::strftime(date, sizeof(date), "%Y%m%d", &tm_utc);
  return Timestamp{amz, date};
}

std::string StatusCodeToMessage(int code, const std::string& body) {
  std::ostringstream oss;
  oss << "HTTP " << code;
  if (!body.empty()) oss << ": " << body.substr(0, 200);
  return oss.str();
}

}  // namespace

MinioObjectStore::MinioObjectStore(MinioOptions options) : options_(std::move(options)) {}

Status MinioObjectStore::DoRequest(const std::string& method, const std::string& bucket,
                                    const std::string& key, const std::string& body,
                                    HttpResponse* out_resp) {
  Timestamp ts = NowUtc();
  std::string payload_hash = Sha256Hex(body);
  std::string canonical_path = CanonicalPath(bucket, key);
  std::string host_header = options_.host + ":" + std::to_string(options_.port);

  // Canonical headers must be sorted by lower-cased header name; these three
  // already are ("host" < "x-amz-content-sha256" < "x-amz-date").
  std::ostringstream canonical_headers;
  canonical_headers << "host:" << host_header << "\n"
                     << "x-amz-content-sha256:" << payload_hash << "\n"
                     << "x-amz-date:" << ts.amz_date << "\n";
  const std::string signed_headers = "host;x-amz-content-sha256;x-amz-date";

  std::ostringstream canonical_request;
  canonical_request << method << "\n"
                     << canonical_path << "\n"
                     << "" /* no query string */ << "\n"
                     << canonical_headers.str() << "\n"
                     << signed_headers << "\n"
                     << payload_hash;

  std::string credential_scope = ts.date_stamp + "/" + options_.region + "/" + kService + "/aws4_request";
  std::ostringstream string_to_sign;
  string_to_sign << kAlgorithm << "\n"
                  << ts.amz_date << "\n"
                  << credential_scope << "\n"
                  << Sha256Hex(canonical_request.str());

  // SigV4 key-derivation chain: HMAC(HMAC(HMAC(HMAC("AWS4"+secret, date),
  // region), service), "aws4_request").
  std::string k_date = HmacRaw("AWS4" + options_.secret_key, ts.date_stamp);
  std::string k_region = HmacRaw(k_date, options_.region);
  std::string k_service = HmacRaw(k_region, kService);
  std::string k_signing = HmacRaw(k_service, "aws4_request");
  std::string signature = HmacHex(k_signing, string_to_sign.str());

  std::ostringstream authorization;
  authorization << kAlgorithm << " Credential=" << options_.access_key << "/" << credential_scope
                << ", SignedHeaders=" << signed_headers << ", Signature=" << signature;

  HttpRequest req;
  req.method = method;
  req.host = options_.host;
  req.port = options_.port;
  req.path = canonical_path;
  req.body = body;
  req.headers["x-amz-content-sha256"] = payload_hash;
  req.headers["x-amz-date"] = ts.amz_date;
  req.headers["Authorization"] = authorization.str();

  return HttpClient::Send(req, out_resp);
}

Status MinioObjectStore::PutObject(const std::string& bucket, const std::string& key,
                                    const std::string& data) {
  HttpResponse resp;
  Status s = DoRequest("PUT", bucket, key, data, &resp);
  if (!s.ok()) return s;  // transport-level failure, already NetworkError

  if (resp.status_code == 200) {
    LOG_SUCCESS(kTag, "PUT " << bucket << "/" << key << " (" << data.size() << " bytes)");
    return Status::OK();
  }
  if (resp.status_code >= 500) {
    // MinIO under load/throttled -- this is exactly what RetryingObjectStore
    // + ExponentialBackoff is there to recover from.
    return Status::NetworkError(StatusCodeToMessage(resp.status_code, resp.body));
  }
  return Status::IOError("PutObject " + bucket + "/" + key + " failed: " +
                          StatusCodeToMessage(resp.status_code, resp.body));
}

Status MinioObjectStore::GetObject(const std::string& bucket, const std::string& key,
                                    std::string* out_data) {
  HttpResponse resp;
  Status s = DoRequest("GET", bucket, key, "", &resp);
  if (!s.ok()) return s;

  if (resp.status_code == 200) {
    *out_data = std::move(resp.body);
    return Status::OK();
  }
  if (resp.status_code == 404) return Status::NotFound("object not found: " + bucket + "/" + key);
  if (resp.status_code >= 500) return Status::NetworkError(StatusCodeToMessage(resp.status_code, resp.body));
  return Status::IOError("GetObject " + bucket + "/" + key + " failed: " +
                          StatusCodeToMessage(resp.status_code, resp.body));
}

Status MinioObjectStore::DeleteObject(const std::string& bucket, const std::string& key) {
  HttpResponse resp;
  Status s = DoRequest("DELETE", bucket, key, "", &resp);
  if (!s.ok()) return s;

  // S3/MinIO DELETE is idempotent: 204 (deleted) and 404 (already gone) are
  // both "the object isn't there anymore", which is what the caller wants.
  if (resp.status_code == 204 || resp.status_code == 404) return Status::OK();
  if (resp.status_code >= 500) return Status::NetworkError(StatusCodeToMessage(resp.status_code, resp.body));
  return Status::IOError("DeleteObject " + bucket + "/" + key + " failed: " +
                          StatusCodeToMessage(resp.status_code, resp.body));
}

Status MinioObjectStore::EnsureBucket(const std::string& bucket) {
  HttpResponse resp;
  Status s = DoRequest("PUT", bucket, "", "", &resp);
  if (!s.ok()) return s;

  if (resp.status_code == 200 || resp.status_code == 409) {
    // 409 == BucketAlreadyOwnedByYou (or AlreadyExists) -- fine, idempotent.
    return Status::OK();
  }
  if (resp.status_code >= 500) return Status::NetworkError(StatusCodeToMessage(resp.status_code, resp.body));
  return Status::IOError("EnsureBucket " + bucket + " failed: " +
                          StatusCodeToMessage(resp.status_code, resp.body));
}

}  // namespace engine
