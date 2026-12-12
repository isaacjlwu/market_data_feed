#pragma once

#include <charconv>
#include <cstdint>
#include <fstream>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <time.h>
#include <vector>

namespace live {

class Config {
 public:
  explicit Config(const std::string& path) : path_(path) {
    std::ifstream input(path);
    if (!input) throw std::runtime_error("cannot open config: " + path);
    std::string section;
    std::string line;
    while (std::getline(input, line)) {
      line = trim(line);
      if (line.empty() || line[0] == '#' || line[0] == ';') continue;
      if (line.front() == '[' && line.back() == ']') {
        section = trim(line.substr(1, line.size() - 2));
        continue;
      }
      const auto separator = line.find('=');
      if (separator == std::string::npos) throw std::runtime_error("invalid config line: " + line);
      const std::string key = trim(line.substr(0, separator));
      values_[section.empty() ? key : section + "." + key] = trim(line.substr(separator + 1));
    }
  }

  std::string get(const std::string& key) const {
    const auto found = values_.find(key);
    if (found == values_.end() || found->second.empty()) throw std::runtime_error("missing config: " + key);
    return found->second;
  }

  std::string get(const std::string& key, const std::string& fallback) const {
    const auto found = values_.find(key);
    return found == values_.end() ? fallback : found->second;
  }

  template <typename T>
  T number(const std::string& key, T fallback) const {
    const auto found = values_.find(key);
    if (found == values_.end() || found->second.empty()) return fallback;
    T value{};
    const auto parsed = std::from_chars(found->second.data(), found->second.data() + found->second.size(), value);
    if (parsed.ec != std::errc{} || parsed.ptr != found->second.data() + found->second.size()) {
      throw std::runtime_error("invalid numeric config: " + key);
    }
    return value;
  }

  bool boolean(const std::string& key, bool fallback) const {
    const auto found = values_.find(key);
    if (found == values_.end()) return fallback;
    if (found->second == "true" || found->second == "1" || found->second == "yes") return true;
    if (found->second == "false" || found->second == "0" || found->second == "no") return false;
    throw std::runtime_error("invalid boolean config: " + key);
  }

  std::vector<std::string> list(const std::string& key) const {
    std::vector<std::string> result;
    std::string value = get(key);
    std::size_t begin = 0;
    while (begin <= value.size()) {
      const auto end = value.find(',', begin);
      std::string item = trim(value.substr(begin, end == std::string::npos ? end : end - begin));
      if (!item.empty()) result.push_back(std::move(item));
      if (end == std::string::npos) break;
      begin = end + 1;
    }
    if (result.empty()) throw std::runtime_error("empty config list: " + key);
    return result;
  }

  const std::string& path() const { return path_; }

 private:
  static std::string trim(std::string_view value) {
    const auto first = value.find_first_not_of(" \t\r\n");
    if (first == std::string_view::npos) return {};
    const auto last = value.find_last_not_of(" \t\r\n");
    return std::string(value.substr(first, last - first + 1));
  }

  std::string path_;
  std::map<std::string, std::string, std::less<>> values_;
};

inline std::int64_t monotonic_now_ns() {
  timespec value{};
  if (::clock_gettime(CLOCK_MONOTONIC, &value) != 0) throw std::runtime_error("clock_gettime failed");
  return static_cast<std::int64_t>(value.tv_sec) * 1'000'000'000LL + value.tv_nsec;
}

}  // namespace live
