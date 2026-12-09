#include "trader/providers/nasdaq/itch_handler.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace {

namespace itch = CppTrader::ITCH;

constexpr std::size_t kBufferSize = 1024 * 1024;

struct ScanSummary {
  bool ok{false};
  bool complete{false};
  bool limit_reached{false};
  std::uint64_t bytes_read{0};
  std::uint64_t bytes_consumed{0};
  std::uint64_t records{0};
  std::uint64_t messages{0};
  std::uint64_t unknown_messages{0};
  std::uint64_t length_errors{0};
  std::uint64_t truncated_frames{0};
  std::uint64_t trailing_bytes{0};
  std::array<std::uint64_t, 256> type_counts{};
  std::array<std::uint64_t, 256> length_error_counts{};
  std::string error;
};

class CountingHandler final : public itch::ITCHHandler {
 public:
  std::uint64_t messages() const { return messages_; }
  std::uint64_t unknown_messages() const { return unknown_messages_; }

 protected:
  bool onMessage(const itch::SystemEventMessage&) override { return count_known(); }
  bool onMessage(const itch::StockDirectoryMessage&) override { return count_known(); }
  bool onMessage(const itch::StockTradingActionMessage&) override { return count_known(); }
  bool onMessage(const itch::RegSHOMessage&) override { return count_known(); }
  bool onMessage(const itch::MarketParticipantPositionMessage&) override { return count_known(); }
  bool onMessage(const itch::MWCBDeclineMessage&) override { return count_known(); }
  bool onMessage(const itch::MWCBStatusMessage&) override { return count_known(); }
  bool onMessage(const itch::IPOQuotingMessage&) override { return count_known(); }
  bool onMessage(const itch::AddOrderMessage&) override { return count_known(); }
  bool onMessage(const itch::AddOrderMPIDMessage&) override { return count_known(); }
  bool onMessage(const itch::OrderExecutedMessage&) override { return count_known(); }
  bool onMessage(const itch::OrderExecutedWithPriceMessage&) override { return count_known(); }
  bool onMessage(const itch::OrderCancelMessage&) override { return count_known(); }
  bool onMessage(const itch::OrderDeleteMessage&) override { return count_known(); }
  bool onMessage(const itch::OrderReplaceMessage&) override { return count_known(); }
  bool onMessage(const itch::TradeMessage&) override { return count_known(); }
  bool onMessage(const itch::CrossTradeMessage&) override { return count_known(); }
  bool onMessage(const itch::BrokenTradeMessage&) override { return count_known(); }
  bool onMessage(const itch::NOIIMessage&) override { return count_known(); }
  bool onMessage(const itch::RPIIMessage&) override { return count_known(); }
  bool onMessage(const itch::LULDAuctionCollarMessage&) override { return count_known(); }

  bool onMessage(const itch::UnknownMessage&) override {
    ++unknown_messages_;
    return true;
  }

 private:
  bool count_known() {
    ++messages_;
    return true;
  }

  std::uint64_t messages_{0};
  std::uint64_t unknown_messages_{0};
};

class BufferedInput {
 public:
  explicit BufferedInput(const char* path)
      : input_(path, std::ios::binary), buffer_(kBufferSize) {}

  bool is_open() const { return input_.is_open(); }
  bool read_failed() const { return read_failed_; }
  std::uint64_t bytes_read() const { return bytes_read_; }

  std::size_t read(std::uint8_t* output, std::size_t size) {
    std::size_t offset = 0;
    while (offset < size) {
      if (position_ == buffered_) {
        input_.read(reinterpret_cast<char*>(buffer_.data()),
                    static_cast<std::streamsize>(buffer_.size()));
        const std::streamsize count = input_.gcount();
        position_ = 0;
        buffered_ = count > 0 ? static_cast<std::size_t>(count) : 0;
        bytes_read_ += static_cast<std::uint64_t>(count > 0 ? count : 0);
        if (input_.bad()) {
          read_failed_ = true;
        }
        if (buffered_ == 0) {
          break;
        }
      }

      const std::size_t count =
          std::min(size - offset, buffered_ - position_);
      std::memcpy(output + offset, buffer_.data() + position_, count);
      offset += count;
      position_ += count;
      if (read_failed_ && position_ == buffered_) {
        break;
      }
    }
    return offset;
  }

 private:
  std::ifstream input_;
  std::vector<std::uint8_t> buffer_;
  std::size_t position_{0};
  std::size_t buffered_{0};
  std::uint64_t bytes_read_{0};
  bool read_failed_{false};
};

ScanSummary scan_file(const char* path, std::uint64_t limit) {
  ScanSummary summary;
  BufferedInput input(path);
  if (!input.is_open()) {
    summary.error = "open_failed";
    return summary;
  }

  CountingHandler handler;
  std::array<std::uint8_t, 2> prefix{};
  std::vector<std::uint8_t> payload;
  while (limit == 0 || summary.records < limit) {
    const std::size_t prefix_size = input.read(prefix.data(), prefix.size());
    summary.bytes_consumed += static_cast<std::uint64_t>(prefix_size);
    if (prefix_size < prefix.size()) {
      if (input.read_failed()) {
        summary.error = "read_failed";
      } else if (prefix_size != 0) {
        ++summary.truncated_frames;
        summary.trailing_bytes = prefix_size;
        summary.error = "truncated_frame";
      }
      break;
    }

    const std::uint16_t message_size = static_cast<std::uint16_t>(
        (static_cast<std::uint16_t>(prefix[0]) << 8) |
        static_cast<std::uint16_t>(prefix[1]));
    payload.resize(message_size);
    const std::size_t payload_size =
        message_size == 0 ? 0 : input.read(payload.data(), payload.size());
    summary.bytes_consumed += static_cast<std::uint64_t>(payload_size);
    if (payload_size < payload.size()) {
      if (input.read_failed()) {
        summary.error = "read_failed";
      } else {
        ++summary.truncated_frames;
        summary.trailing_bytes = prefix.size() + payload_size;
        summary.error = "truncated_frame";
      }
      break;
    }

    ++summary.records;
    if (!payload.empty()) {
      ++summary.type_counts[payload[0]];
    }
    if (!handler.ProcessMessage(payload.data(), payload.size())) {
      ++summary.length_errors;
      ++summary.length_error_counts[payload.empty() ? 0 : payload[0]];
    }
    if (input.read_failed()) {
      summary.error = "read_failed";
      break;
    }
  }

  summary.bytes_read = input.bytes_read();
  summary.messages = handler.messages();
  summary.unknown_messages = handler.unknown_messages();
  summary.limit_reached = limit != 0 && summary.records >= limit;
  summary.ok = summary.error.empty();
  summary.complete = summary.ok && !summary.limit_reached;
  return summary;
}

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

void print_summary(const ScanSummary& summary, std::uint64_t limit) {
  std::cout << "{\"ok\":" << (summary.ok ? "true" : "false")
            << ",\"complete\":" << (summary.complete ? "true" : "false")
            << ",\"limit\":" << limit << ",\"limit_reached\":"
            << (summary.limit_reached ? "true" : "false")
            << ",\"bytes_read\":" << summary.bytes_read
            << ",\"bytes_consumed\":" << summary.bytes_consumed
            << ",\"records\":" << summary.records
            << ",\"messages\":" << summary.messages
            << ",\"unknown_messages\":" << summary.unknown_messages
            << ",\"length_errors\":" << summary.length_errors
            << ",\"truncated_frames\":" << summary.truncated_frames
            << ",\"trailing_bytes\":" << summary.trailing_bytes
            << ",\"types\":{";
  print_counts(summary.type_counts);
  std::cout << "},\"length_error_types\":{";
  print_counts(summary.length_error_counts);
  std::cout << '}';
  if (!summary.error.empty()) {
    std::cout << ",\"error\":\"" << summary.error << '"';
  }
  std::cout << "}\n";
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 2 || argc > 3) {
    std::cerr << "usage: itch_reference_scan <file> [limit]\n";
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

  const ScanSummary summary = scan_file(argv[1], limit);
  print_summary(summary, limit);
  return summary.ok ? 0 : 1;
}
