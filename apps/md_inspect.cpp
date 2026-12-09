#include "market/event.h"
#include "market/ingest/custom_protocol.h"
#include "market/ingest/itch.h"
#include "market/mmap_journal.h"

#include <algorithm>
#include <array>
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
  bool json{false};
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

std::string ascii_bytes(const std::uint8_t* data, std::size_t size, std::size_t maximum) {
  const std::size_t count = std::min(size, maximum);
  std::string out;
  out.reserve(count);
  for (std::size_t index = 0; index < count; ++index) {
    const std::uint8_t value = data[index];
    out.push_back(value >= 32 && value < 127 ? static_cast<char>(value) : '.');
  }
  if (count < size) out += "...";
  return out;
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

const char* side_name(md::Side side) {
  switch (side) {
    case md::Side::Unknown: return "unknown";
    case md::Side::Buy: return "buy";
    case md::Side::Sell: return "sell";
  }
  return "unknown";
}

const char* order_action_name(md::OrderAction action) {
  switch (action) {
    case md::OrderAction::Unknown: return "unknown";
    case md::OrderAction::Add: return "add";
    case md::OrderAction::Cancel: return "cancel";
    case md::OrderAction::Execute: return "execute";
    case md::OrderAction::Delete: return "delete";
    case md::OrderAction::Replace: return "replace";
  }
  return "unknown";
}

const char* update_action_name(md::UpdateAction action) {
  switch (action) {
    case md::UpdateAction::New: return "new";
    case md::UpdateAction::Change: return "change";
    case md::UpdateAction::Delete: return "delete";
  }
  return "unknown";
}

const char* session_state_name(md::SessionState state) {
  switch (state) {
    case md::SessionState::Disconnected: return "disconnected";
    case md::SessionState::Connecting: return "connecting";
    case md::SessionState::Synchronizing: return "synchronizing";
    case md::SessionState::Streaming: return "streaming";
    case md::SessionState::Closed: return "closed";
    case md::SessionState::Error: return "error";
  }
  return "unknown";
}

const char* continuity_name(md::Continuity continuity) {
  switch (continuity) {
    case md::Continuity::Strict: return "strict";
    case md::Continuity::Session: return "session";
    case md::Continuity::HeartbeatOnly: return "heartbeat";
    case md::Continuity::OfflineOrder: return "offline-order";
  }
  return "unknown";
}

const char* custom_type_name(md::custom::MessageType type) {
  switch (type) {
    case md::custom::MessageType::Heartbeat: return "Heartbeat";
    case md::custom::MessageType::Trade: return "Trade";
    case md::custom::MessageType::Snapshot: return "Snapshot";
  }
  return "Unknown";
}

const char* decode_status_name(md::custom::DecodeStatus status) {
  switch (status) {
    case md::custom::DecodeStatus::Ok: return "ok";
    case md::custom::DecodeStatus::Duplicate: return "duplicate";
    case md::custom::DecodeStatus::Gap: return "gap";
  }
  return "unknown";
}

std::string ns_text(std::int64_t value) {
  if (value == md::kUnavailableSequence) return "-";
  return std::to_string(value);
}

std::string scaled(std::int64_t value, std::uint32_t scale) {
  if (scale <= 1) return std::to_string(value);
  const bool negative = value < 0;
  const std::uint64_t magnitude =
      negative ? static_cast<std::uint64_t>(-(value + 1)) + 1 : static_cast<std::uint64_t>(value);
  const std::uint64_t whole = magnitude / scale;
  const std::uint64_t fraction = magnitude % scale;
  std::uint32_t digits = 0;
  for (std::uint32_t remainder = scale; remainder > 1; remainder /= 10) ++digits;
  std::ostringstream out;
  if (negative) out << '-';
  out << whole << '.' << std::setw(static_cast<int>(digits)) << std::setfill('0') << fraction;
  return out.str();
}

void print_time_fields(const md::MarketEvent& event, std::string_view indent) {
  std::cout << indent << "time: exchange_ns=" << ns_text(event.exchange_time_ns)
            << " receive_ns=" << ns_text(event.receive_time_ns)
            << " send_mono_ns=" << ns_text(event.send_mono_ns)
            << " preprocess_ns=" << ns_text(event.preprocess_time_ns)
            << " dispatch_ns=" << ns_text(event.dispatch_time_ns)
            << " consume_ns=" << ns_text(event.consume_time_ns) << '\n';
}

void print_event_human(const md::MarketEvent& event, std::string_view indent,
                       bool include_local_sequence) {
  std::cout << indent << event_kind_name(event.kind)
            << " source=" << event.source_id
            << " instrument=" << event.instrument_id
            << " protocol=" << protocol_name(static_cast<std::uint8_t>(event.protocol));
  if (include_local_sequence) std::cout << " local_seq=" << event.local_sequence;
  std::cout << " seq=" << event.source_sequence
            << " session=" << session_state_name(event.session_state)
            << " continuity=" << continuity_name(event.continuity) << '\n';

  print_time_fields(event, std::string(indent) + "  ");
  std::cout << indent << "  prices: last=" << scaled(event.last_price, event.price_scale);
  auto append_price = [&](const char* name, std::int64_t value) {
    if (value != 0) std::cout << ' ' << name << '=' << scaled(value, event.price_scale);
  };
  append_price("open", event.open_price);
  append_price("high", event.high_price);
  append_price("low", event.low_price);
  append_price("pre_close", event.pre_close_price);
  append_price("upper", event.upper_limit_price);
  append_price("lower", event.lower_limit_price);
  std::cout << '\n';
  if (event.total_volume != 0 || event.total_turnover != 0 ||
      event.open_interest != 0 || event.channel_id != 0) {
    std::cout << indent << "  stats: volume=" << event.total_volume
              << " turnover=" << scaled(event.total_turnover, event.amount_scale)
              << " open_interest=" << event.open_interest;
    if (event.channel_id != 0) std::cout << " channel=" << event.channel_id;
    std::cout << " flags=0x" << std::hex << event.flags << std::dec << '\n';
  }

  std::size_t levels = std::min<std::size_t>(event.depth, md::kMaxDepth);
  if (levels == 0 && (event.bid_prices[0] != 0 || event.ask_prices[0] != 0)) levels = 1;
  if (levels > 0) {
    std::cout << indent << "  depth=" << static_cast<unsigned>(event.depth) << '\n';
    for (std::size_t level = levels; level > 0; --level) {
      const std::size_t index = level - 1;
      if (event.ask_prices[index] == 0 && event.ask_quantities[index] == 0) continue;
      std::cout << indent << "    ASK " << level << ' '
                << scaled(event.ask_prices[index], event.price_scale) << " x "
                << event.ask_quantities[index] << '\n';
    }
    for (std::size_t level = 0; level < levels; ++level) {
      if (event.bid_prices[level] == 0 && event.bid_quantities[level] == 0) continue;
      std::cout << indent << "    BID " << (level + 1) << ' '
                << scaled(event.bid_prices[level], event.price_scale) << " x "
                << event.bid_quantities[level] << '\n';
    }
  }

  if (event.kind == md::EventKind::Trade || event.trade_price != 0 ||
      event.trade_quantity != 0) {
    std::cout << indent << "  trade: price=" << scaled(event.trade_price, event.price_scale)
              << " qty=" << event.trade_quantity << " side=" << side_name(event.side);
    if (event.order_reference != 0) std::cout << " order_ref=" << event.order_reference;
    if (event.bid_order_reference != 0) std::cout << " bid_ref=" << event.bid_order_reference;
    if (event.ask_order_reference != 0) std::cout << " ask_ref=" << event.ask_order_reference;
    std::cout << '\n';
  }
  const bool has_order = event.kind == md::EventKind::Order ||
                         event.kind == md::EventKind::OrderBookDelta ||
                         event.order_action != md::OrderAction::Unknown ||
                         event.order_price != 0 || event.order_quantity != 0 ||
                         event.new_order_reference != 0;
  if (has_order) {
    std::cout << indent << "  order: action=" << order_action_name(event.order_action)
              << " update=" << update_action_name(event.update_action)
              << " side=" << side_name(event.side)
              << " price=" << scaled(event.order_price, event.price_scale)
              << " qty=" << event.order_quantity
              << " ref=" << event.order_reference
              << " new_ref=" << event.new_order_reference
              << " bid_ref=" << event.bid_order_reference
              << " ask_ref=" << event.ask_order_reference << '\n';
  }
  if (event.tracking_number != 0 || event.stock_locate != 0 ||
      event.state_code != 0 || event.entry_type != 0) {
    std::cout << indent << "  refs: tracking=" << event.tracking_number
              << " locate=" << event.stock_locate
              << " state_code=" << static_cast<int>(event.state_code)
              << " entry_type=" << static_cast<int>(event.entry_type) << '\n';
  }
}

template <std::size_t N>
std::string fixed_text(const std::array<char, N>& text) {
  std::size_t length = 0;
  while (length < N && text[length] != '\0') ++length;
  while (length > 0 && (text[length - 1] == ' ' || text[length - 1] == '\0')) --length;
  return std::string(text.data(), length);
}

void print_itch_message_human(const md::ItchMessage& message, std::string_view indent) {
  std::cout << indent << "ITCH " << message.type
            << " len=" << message.message_length
            << " stock=\"" << fixed_text(message.stock) << "\""
            << " locate=" << message.stock_locate
            << " tracking=" << message.tracking_number
            << " timestamp_ns=" << message.timestamp
            << " known=" << (message.known ? "yes" : "no") << '\n';
  std::cout << indent << "  ";
  auto field = [&](const char* name, auto value) {
    if (value != 0) std::cout << name << '=' << value << ' ';
  };
  auto char_field = [&](const char* name, char value) {
    if (value != 0 && value != ' ') std::cout << name << '=' << value << ' ';
  };
  field("price", message.price);
  field("exec_price", message.execution_price);
  field("cross_price", message.cross_price);
  field("shares", message.shares);
  field("exec_shares", message.executed_shares);
  field("cancel_shares", message.canceled_shares);
  field("order_ref", message.order_reference);
  field("new_ref", message.new_order_reference);
  field("match", message.match_number);
  field("paired", message.paired_shares);
  field("imbalance", message.imbalance_shares);
  field("far", message.far_price);
  field("near", message.near_price);
  field("ref", message.current_reference_price);
  field("min", message.minimum_allowable_price);
  field("max", message.maximum_allowable_price);
  field("near_exec", message.near_execution_price);
  field("lot", message.round_lot_size);
  char_field("side", message.buy_sell_indicator);
  char_field("event", message.event_code);
  char_field("state", message.trading_state);
  char_field("market", message.market_category);
  if (message.reason[0] != 0 && message.reason[0] != ' ') {
    std::cout << "reason=\"" << fixed_text(message.reason) << "\" ";
  }
  std::cout << '\n';
}

std::uint64_t parse_u64(const std::string& text) {
  std::size_t consumed = 0;
  const auto value = std::stoull(text, &consumed, 0);
  if (consumed != text.size()) throw std::runtime_error("invalid number: " + text);
  return value;
}

Options parse(int argc, char** argv) {
  if (argc < 2) {
    throw std::runtime_error(
        "usage: md_inspect <list|raw|norm> --dir <path> [--json] [options]");
  }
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
    } else if (argument == "--json") {
      options.json = true;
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
  if (options.json) {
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

  std::cout << std::left << std::setw(46) << "FILE" << std::setw(7) << "STREAM"
            << std::setw(8) << "SOURCE" << std::setw(12) << "INSTRUMENT"
            << std::setw(9) << "SEGMENT" << std::setw(9) << "STATUS"
            << std::setw(9) << "FRAMES" << std::setw(12) << "BYTES" << '\n';
  for (const auto& file : files) {
    md::SegmentReader reader(file);
    if (!reader.ok()) {
      std::cout << std::left << std::setw(46) << file.filename().string()
                << "error: " << reader.last_error() << '\n';
      continue;
    }
    const auto& header = reader.header();
    const bool global = header.stream_kind != 0 && header.source_id == 0 &&
                        header.instrument_id == 0;
    const std::string source_text = global ? "-" : std::to_string(header.source_id);
    const std::string instrument_text = global ? "-" : std::to_string(header.instrument_id);
    std::cout << std::left << std::setw(46) << file.filename().string()
              << std::setw(7) << (header.stream_kind == 0 ? "raw" : "norm")
              << std::setw(8) << source_text
              << std::setw(12) << instrument_text
              << std::setw(9) << header.segment_sequence
              << std::setw(9) << status_name(header.status)
              << std::setw(9) << header.frame_count
              << std::setw(12) << header.segment_bytes << '\n';
  }
  return 0;
}

void print_raw_frame(const md::SegmentFrame& frame, const Options& options,
                     std::uint64_t& printed) {
  const auto& header = frame.header;
  if (options.json) {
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
    return;
  }

  std::cout << '[' << (printed + 1) << "] raw"
            << " stream_seq=" << header.stream_sequence
            << " capture=" << capture_name(header.capture_kind)
            << " protocol=" << protocol_name(header.protocol)
            << " source=" << header.source_id
            << " instrument=" << header.instrument_id
            << " source_seq=" << header.source_sequence
            << " exchange_ns=" << ns_text(header.exchange_time_ns)
            << " receive_ns=" << ns_text(header.receive_time_ns)
            << " bytes=" << frame.payload.size() << '\n';
  std::cout << "    payload: hex="
            << hex_bytes(frame.payload.data(), frame.payload.size(),
                         options.hex ? frame.payload.size() : 64)
            << " ascii=\"" << ascii_bytes(frame.payload.data(), frame.payload.size(), 64)
            << "\"\n";

  const bool event_payload =
      (header.capture_kind == static_cast<std::uint8_t>(md::SegmentCaptureKind::NativeCallback) ||
       header.capture_kind == static_cast<std::uint8_t>(md::SegmentCaptureKind::Normalized)) &&
      frame.payload.size() == sizeof(md::MarketEvent);
  if (event_payload) {
    md::MarketEvent event{};
    std::memcpy(&event, frame.payload.data(), sizeof(event));
    if (event.source_id == 0) event.source_id = header.source_id;
    if (event.instrument_id == 0) event.instrument_id = header.instrument_id;
    print_event_human(event, "    ", false);
  } else if (header.protocol == static_cast<std::uint8_t>(md::Protocol::Custom) &&
             header.capture_kind == static_cast<std::uint8_t>(md::SegmentCaptureKind::WireBytes)) {
    md::custom::CustomDecoder decoder;
    const auto decoded = decoder.feed(frame.payload.data(), frame.payload.size());
    if (decoded.empty()) {
      std::cout << "    custom wire: undecodable, hex="
                << hex_bytes(frame.payload.data(), frame.payload.size(),
                             options.hex ? frame.payload.size() : 64)
                << " ascii=\"" << ascii_bytes(frame.payload.data(), frame.payload.size(), 64)
                << "\"\n";
    } else {
      for (const auto& item : decoded) {
        std::cout << "    custom " << custom_type_name(item.frame.type)
                  << " channel=" << item.frame.channel_id
                  << " seq=" << item.frame.sequence
                  << " status=" << decode_status_name(item.status) << '\n';
        md::MarketEvent event = item.frame.event;
        if (event.source_id == 0) event.source_id = header.source_id;
        if (event.instrument_id == 0) event.instrument_id = header.instrument_id;
        print_event_human(event, "      ", false);
      }
    }
  } else if (header.protocol == static_cast<std::uint8_t>(md::Protocol::Itch) &&
             header.capture_kind == static_cast<std::uint8_t>(md::SegmentCaptureKind::WireBytes)) {
    std::size_t messages = 0;
    md::ItchParser parser(
        [&](const md::ItchMessage& message) {
          ++messages;
          print_itch_message_human(message, "    ");
        },
        [&](const md::MarketEvent& event) {
          md::MarketEvent display = event;
          display.source_id = header.source_id;
          print_event_human(display, "    ", false);
        },
        [&](const md::ItchError& error) {
          std::cout << "    ITCH error code=" << static_cast<unsigned>(error.code)
                    << " type=" << error.type
                    << " offset=" << error.record_offset << '\n';
        });
    parser.feed(frame.payload.data(), frame.payload.size());
    parser.finish();
    if (messages == 0) {
      std::cout << "    ITCH wire: undecodable, hex="
                << hex_bytes(frame.payload.data(), frame.payload.size(),
                             options.hex ? frame.payload.size() : 64)
                << " ascii=\"" << ascii_bytes(frame.payload.data(), frame.payload.size(), 64)
                << "\"\n";
    }
  } else {
    std::cout << "    wire: hex="
              << hex_bytes(frame.payload.data(), frame.payload.size(),
                           options.hex ? frame.payload.size() : 64)
              << " ascii=\"" << ascii_bytes(frame.payload.data(), frame.payload.size(), 64)
              << "\"\n";
  }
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

  if (options.json) {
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
    return;
  }

  std::cout << '[' << (printed + 1) << "] norm"
            << " stream_seq=" << frame.header.stream_sequence
            << " bytes=" << frame.payload.size() << '\n';
  print_event_human(event, "    ", true);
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
