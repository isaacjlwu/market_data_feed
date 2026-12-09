#include "market/mmap_journal.h"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <limits>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

namespace {

namespace fs = std::filesystem;

struct Options {
  std::string command;
  fs::path directory;
  md::SegmentStreamKind kind{md::SegmentStreamKind::Raw};
  bool kind_set{false};
  std::uint32_t source_filter{0};
  bool source_set{false};
  std::uint32_t instrument_filter{0};
  bool instrument_set{false};
  std::uint64_t from_sequence{0};
  std::uint64_t to_sequence{0};
  std::uint64_t limit{20};
  bool hex{false};
};

std::string escape(std::string_view text) {
  std::string out;
  out.reserve(text.size() + 8);
  for (char value : text) {
    switch (value) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default: out += value; break;
    }
  }
  return out;
}

std::string hex_bytes(const std::uint8_t* data, std::size_t size, std::size_t maximum) {
  const std::size_t count = std::min(size, maximum);
  std::ostringstream out;
  out << std::hex << std::setfill('0');
  for (std::size_t index = 0; index < count; ++index) {
    out << std::setw(2) << static_cast<unsigned>(data[index]);
  }
  if (count < size) out << "...";
  return out.str();
}

const char* status_name(std::uint32_t status) {
  switch (static_cast<md::SegmentStatus>(status)) {
    case md::SegmentStatus::PreOpen: return "preopen";
    case md::SegmentStatus::Normal: return "normal";
    case md::SegmentStatus::Sealed: return "sealed";
  }
  return "unknown";
}

const char* capture_name(std::uint8_t kind) {
  switch (static_cast<md::SegmentCaptureKind>(kind)) {
    case md::SegmentCaptureKind::WireBytes: return "wire";
    case md::SegmentCaptureKind::NativeCallback: return "native-callback";
    case md::SegmentCaptureKind::Normalized: return "normalized";
  }
  return "unknown";
}

const char* protocol_name(std::uint8_t protocol) {
  switch (static_cast<md::Protocol>(protocol)) {
    case md::Protocol::Custom: return "custom";
    case md::Protocol::Ctp: return "ctp";
    case md::Protocol::OpenCtp: return "openctp";
    case md::Protocol::Xtp: return "xtp";
    case md::Protocol::Itch: return "itch";
    case md::Protocol::Fix: return "fix";
    case md::Protocol::CmeMdp: return "cme-mdp";
    case md::Protocol::NyseArca: return "nyse-arca";
    case md::Protocol::Femas: return "femas";
    case md::Protocol::Esunny: return "esunny";
    case md::Protocol::WebSocket: return "websocket";
    case md::Protocol::Http: return "http";
  }
  return "unknown";
}

const char* event_kind_name(md::EventKind kind) {
  switch (kind) {
    case md::EventKind::Quote: return "Quote";
    case md::EventKind::Trade: return "Trade";
    case md::EventKind::OrderBookDelta: return "OrderBookDelta";
    case md::EventKind::Order: return "Order";
    case md::EventKind::InstrumentState: return "InstrumentState";
    case md::EventKind::Session: return "Session";
    case md::EventKind::Heartbeat: return "Heartbeat";
  }
  return "Unknown";
}

std::uint64_t parse_u64(const std::string& text) {
  std::size_t consumed = 0;
  const auto value = std::stoull(text, &consumed, 0);
  if (consumed != text.size()) throw std::runtime_error("invalid number: " + text);
  return value;
}

Options parse(int argc, char** argv) {
  if (argc < 2) throw std::runtime_error("usage: md_inspect <list|raw|norm> --dir <path> [options]");
  Options options;
  options.command = argv[1];
  for (int index = 2; index < argc; ++index) {
    const std::string argument = argv[index];
    auto next = [&]() -> std::string {
      if (index + 1 >= argc) throw std::runtime_error("missing value for " + argument);
      return argv[++index];
    };
    if (argument == "--dir") {
      options.directory = next();
    } else if (argument == "--kind") {
      const auto value = next();
      if (value == "raw") options.kind = md::SegmentStreamKind::Raw;
      else if (value == "norm") options.kind = md::SegmentStreamKind::Normalized;
      else throw std::runtime_error("unknown kind: " + value);
      options.kind_set = true;
    } else if (argument == "--source") {
      options.source_filter = static_cast<std::uint32_t>(parse_u64(next()));
      options.source_set = true;
    } else if (argument == "--instrument") {
      options.instrument_filter = static_cast<std::uint32_t>(parse_u64(next()));
      options.instrument_set = true;
    } else if (argument == "--from-seq") {
      options.from_sequence = parse_u64(next());
    } else if (argument == "--to-seq") {
      options.to_sequence = parse_u64(next());
    } else if (argument == "--limit") {
      options.limit = parse_u64(next());
    } else if (argument == "--hex") {
      options.hex = true;
    } else {
      throw std::runtime_error("unknown argument: " + argument);
    }
  }
  if (options.directory.empty()) throw std::runtime_error("--dir is required");
  if (options.command == "norm" && !options.kind_set) {
    options.kind = md::SegmentStreamKind::Normalized;
  }
  return options;
}

int list_segments(const Options& options) {
  const auto kind = options.kind_set ? options.kind : md::SegmentStreamKind::Raw;
  const auto files = md::list_segment_files(options.directory, kind);
  if (files.empty()) {
    std::cerr << "no segment files under " << options.directory << '\n';
    return 1;
  }
  for (const auto& file : files) {
    md::SegmentReader reader(file);
    if (!reader.ok()) {
      std::cout << "{\"file\":\"" << escape(file.string())
                << "\",\"error\":\"" << escape(reader.last_error()) << "\"}\n";
      continue;
    }
    const auto& header = reader.header();
    std::cout << "{\"file\":\"" << escape(file.filename().string())
              << "\",\"stream\":\"" << (header.stream_kind == 0 ? "raw" : "norm")
              << "\",\"source\":" << header.source_id
              << ",\"instrument\":" << header.instrument_id
              << ",\"segment\":" << header.segment_sequence
              << ",\"status\":\"" << status_name(header.status)
              << "\",\"frames\":" << header.frame_count
              << ",\"write_offset\":" << header.write_offset
              << ",\"bytes\":" << header.segment_bytes << "}\n";
  }
  return 0;
}

void print_raw_frame(const md::SegmentFrame& frame, const Options& options,
                     std::uint64_t& printed) {
  const auto& header = frame.header;
  std::cout << "{\"stream_seq\":" << header.stream_sequence
            << ",\"source\":" << header.source_id
            << ",\"instrument\":" << header.instrument_id
            << ",\"capture\":\"" << capture_name(header.capture_kind)
            << "\",\"protocol\":\"" << protocol_name(header.protocol)
            << "\",\"source_seq\":" << header.source_sequence
            << ",\"exchange_ns\":" << header.exchange_time_ns
            << ",\"receive_ns\":" << header.receive_time_ns
            << ",\"bytes\":" << frame.payload.size()
            << ",\"hex\":\"" << hex_bytes(frame.payload.data(), frame.payload.size(),
                                          options.hex ? frame.payload.size() : 32)
            << "\"}\n";
  ++printed;
}

int dump_raw(const Options& options) {
  const auto files = md::list_segment_files(options.directory, md::SegmentStreamKind::Raw);
  if (files.empty()) {
    std::cerr << "no raw segment files under " << options.directory << '\n';
    return 1;
  }
  std::uint64_t printed = 0;
  for (const auto& file : files) {
    md::SegmentReader reader(file);
    if (!reader.ok()) continue;
    const auto& header = reader.header();
    if (options.source_set && header.source_id != options.source_filter) continue;
    if (options.instrument_set && header.instrument_id != options.instrument_filter) continue;
    while (printed < options.limit) {
      auto result = reader.next();
      if (result.status != md::SegmentReadStatus::Ok) break;
      print_raw_frame(result.frame, options, printed);
    }
    if (printed >= options.limit) break;
  }
  return printed == 0 ? 1 : 0;
}

void print_normalized_frame(const md::SegmentFrame& frame, const Options& options,
                            std::uint64_t& printed) {
  if (frame.payload.size() != sizeof(md::MarketEvent)) return;
  md::MarketEvent event{};
  std::memcpy(&event, frame.payload.data(), sizeof(event));
  if (options.source_set && event.source_id != options.source_filter) return;
  if (options.instrument_set && event.instrument_id != options.instrument_filter) return;
  if (options.from_sequence != 0 && event.local_sequence < options.from_sequence) return;
  if (options.to_sequence != 0 && event.local_sequence > options.to_sequence) return;

  std::cout << "{\"stream_seq\":" << frame.header.stream_sequence
            << ",\"local_seq\":" << event.local_sequence
            << ",\"source\":" << event.source_id
            << ",\"instrument\":" << event.instrument_id
            << ",\"kind\":\"" << event_kind_name(event.kind)
            << "\",\"protocol\":\"" << protocol_name(static_cast<std::uint8_t>(event.protocol))
            << "\",\"seq\":" << event.source_sequence
            << ",\"exchange_ns\":" << event.exchange_time_ns
            << ",\"receive_ns\":" << event.receive_time_ns
            << ",\"last\":" << event.last_price
            << ",\"trade_price\":" << event.trade_price
            << ",\"trade_qty\":" << event.trade_quantity
            << ",\"depth\":" << static_cast<unsigned>(event.depth)
            << ",\"bid1\":" << event.bid_prices[0]
            << ",\"bid1_qty\":" << event.bid_quantities[0]
            << ",\"ask1\":" << event.ask_prices[0]
            << ",\"ask1_qty\":" << event.ask_quantities[0] << "}\n";
  ++printed;
}

int dump_normalized(const Options& options) {
  md::SegmentStreamReader reader(options.directory, md::SegmentStreamKind::Normalized);
  if (!reader.ok()) {
    std::cerr << reader.last_error() << '\n';
    return 1;
  }
  std::uint64_t printed = 0;
  while (printed < options.limit) {
    auto result = reader.next();
    if (result.status == md::SegmentReadStatus::Ok) {
      print_normalized_frame(result.frame, options, printed);
      continue;
    }
    if (result.status == md::SegmentReadStatus::Empty ||
        result.status == md::SegmentReadStatus::End) {
      break;
    }
    std::cerr << "read error: " << result.error << '\n';
    return 1;
  }
  return printed == 0 ? 1 : 0;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    const Options options = parse(argc, argv);
    if (options.command == "list") return list_segments(options);
    if (options.command == "raw") return dump_raw(options);
    if (options.command == "norm") return dump_normalized(options);
    std::cerr << "unknown command: " << options.command << '\n';
    return 2;
  } catch (const std::exception& error) {
    std::cerr << "md_inspect: " << error.what() << '\n';
    return 2;
  }
}
