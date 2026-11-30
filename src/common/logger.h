#pragma once

#include <mutex>
#include <sstream>
#include <string>

namespace engine {

// Simple, thread-safe, color-coded console logger. The proposal's UI spec
// calls for console logging like "Flushing SSTable_04 to MinIO... Success",
// so background threads (compaction, flush, buffer pool eviction) route
// their status through here.
enum class LogLevel { kDebug, kInfo, kWarn, kError, kSuccess };

class Logger {
 public:
  static Logger& Instance();

  void Log(LogLevel level, const std::string& tag, const std::string& msg);
  void SetEnabled(bool enabled) { enabled_ = enabled; }

 private:
  Logger() = default;
  std::mutex mu_;
  bool enabled_ = true;
};

#define ENGINE_LOG(level, tag, msg)                             \
  do {                                                          \
    std::ostringstream oss_;                                    \
    oss_ << msg;                                                \
    ::engine::Logger::Instance().Log(level, tag, oss_.str());   \
  } while (0)

#define LOG_DEBUG(tag, msg) ENGINE_LOG(::engine::LogLevel::kDebug, tag, msg)
#define LOG_INFO(tag, msg) ENGINE_LOG(::engine::LogLevel::kInfo, tag, msg)
#define LOG_WARN(tag, msg) ENGINE_LOG(::engine::LogLevel::kWarn, tag, msg)
#define LOG_ERROR(tag, msg) ENGINE_LOG(::engine::LogLevel::kError, tag, msg)
#define LOG_SUCCESS(tag, msg) ENGINE_LOG(::engine::LogLevel::kSuccess, tag, msg)

}  // namespace engine
