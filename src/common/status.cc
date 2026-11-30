#include "common/status.h"

namespace engine {

std::string Status::ToString() const {
  if (ok()) return "OK";
  const char* prefix = "Error";
  switch (code_) {
    case Code::kNotFound: prefix = "NotFound"; break;
    case Code::kCorruption: prefix = "Corruption"; break;
    case Code::kIOError: prefix = "IOError"; break;
    case Code::kInvalidArgument: prefix = "InvalidArgument"; break;
    case Code::kNotSupported: prefix = "NotSupported"; break;
    case Code::kNetworkError: prefix = "NetworkError"; break;
    default: break;
  }
  if (message_.empty()) return prefix;
  return std::string(prefix) + ": " + message_;
}

}  // namespace engine
