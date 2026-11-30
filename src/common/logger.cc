#include "common/logger.h"

#include <array>
#include <chrono>
#include <ctime>
#include <iostream>

namespace engine {

namespace {
constexpr const char* kReset = "\033[0m";
constexpr const char* kGray = "\033[90m";
constexpr const char* kCyan = "\033[36m";
constexpr const char* kYellow = "\033[33m";
constexpr const char* kRed = "\033[31m";
constexpr const char* kGreen = "\033[32m";

const char* ColorFor(LogLevel level) {
  switch (level) {
    case LogLevel::kDebug: return kGray;
    case LogLevel::kInfo: return kCyan;
    case LogLevel::kWarn: return kYellow;
    case LogLevel::kError: return kRed;
    case LogLevel::kSuccess: return kGreen;
  }
  return kReset;
}

const char* NameFor(LogLevel level) {
  switch (level) {
    case LogLevel::kDebug: return "DEBUG";
    case LogLevel::kInfo: return "INFO";
    case LogLevel::kWarn: return "WARN";
    case LogLevel::kError: return "ERROR";
    case LogLevel::kSuccess: return "OK";
  }
  return "?";
}

std::string TimestampNow() {
  using namespace std::chrono;
  auto now = system_clock::now();
  auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
  std::time_t t = system_clock::to_time_t(now);
  std::tm tm{};
  localtime_r(&t, &tm);
  std::array<char, 16> buf{};
  std::snprintf(buf.data(), buf.size(), "%02d:%02d:%02d.%03d", tm.tm_hour, tm.tm_min, tm.tm_sec,
                static_cast<int>(ms.count()));
  return std::string(buf.data());
}
}  // namespace

Logger& Logger::Instance() {
  static Logger instance;
  return instance;
}

void Logger::Log(LogLevel level, const std::string& tag, const std::string& msg) {
  if (!enabled_) return;
  std::lock_guard<std::mutex> lock(mu_);
  std::ostream& out = (level == LogLevel::kError) ? std::cerr : std::cout;
  out << kGray << "[" << TimestampNow() << "] " << kReset << ColorFor(level) << "[" << NameFor(level)
      << "]" << kReset << " " << kGray << tag << ": " << kReset << msg << "\n";
}

}  // namespace engine
