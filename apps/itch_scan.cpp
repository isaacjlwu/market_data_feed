#include "market/ingest/itch.h"

#include <charconv>
#include <cstdint>
#include <iostream>
#include <string>

namespace {

std::string type_key(std::size_t value) {
  if (value >= 0x21 && value <= 0x7e && value != '"' && value != '\\') {
    return std::string(1, static_cast<char>(value));
  }
  constexpr char digits[] = "0123456789abcdef";
  std::string key = "0x00";
  key[2] = digits[(value >> 4) & 0x0f];
  key[3] = digits[value & 0x0f];
  return key;
}

void print_counts(const std::array<std::uint64_t, 256>& counts) {
  bool first = true;
  for (std::size_t i = 0; i < counts.size(); ++i) {
    if (counts[i] == 0) {
      continue;
    }
    if (!first) {
      std::cout << ',';
    }
    first = false;
    std::cout << '"' << type_key(i) << "\":" << counts[i];
  }
}

void print_summary(const md::ItchScanSummary& summary,
                   std::uint64_t limit) {
  std::cout << "{\"ok\":" << (summary.ok ? "true" : "false")
            << ",\"complete\":" << (summary.complete ? "true" : "false")
            << ",\"limit\":" << limit
            << ",\"limit_reached\":"
            << (summary.limit_reached ? "true" : "false")
            << ",\"bytes_read\":" << summary.bytes_read
            << ",\"bytes_consumed\":" << summary.stats.bytes_consumed
            << ",\"records\":" << summary.stats.records
            << ",\"messages\":" << summary.stats.messages
            << ",\"unknown_messages\":" << summary.stats.unknown_messages
            << ",\"length_errors\":" << summary.stats.length_errors
            << ",\"truncated_frames\":" << summary.stats.truncated_frames
            << ",\"trailing_bytes\":" << summary.stats.trailing_bytes
            << ",\"events\":" << summary.events << ",\"types\":{";
  print_counts(summary.stats.type_counts);
  std::cout << "},\"length_error_types\":{";
  print_counts(summary.stats.length_error_counts);
  std::cout << "}";
  if (!summary.error.empty()) {
    std::cout << ",\"error\":\"" << summary.error << '"';
  }
  std::cout << "}\n";
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 2 || argc > 3) {
    std::cerr << "usage: itch_scan <file> [limit]\n";
    return 2;
  }

  std::uint64_t limit = 0;
  if (argc == 3) {
    const std::string text = argv[2];
    const char* begin = text.data();
    const char* end = begin + text.size();
    const auto parsed = std::from_chars(begin, end, limit);
    if (text.empty() || parsed.ec != std::errc{} || parsed.ptr != end) {
      std::cout << "{\"ok\":false,\"error\":\"invalid_limit\"}\n";
      return 2;
    }
  }

  const md::ItchScanSummary summary = md::scan_itch_file(argv[1], limit);
  print_summary(summary, limit);
  return summary.ok ? 0 : 1;
}
