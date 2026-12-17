#include "market/ingest/itch.h"

#include <algorithm>
#include <cstring>
#include <fstream>
#include <utility>

namespace md {
namespace {

std::uint8_t byte_value(char value) {
  return static_cast<std::uint8_t>(static_cast<unsigned char>(value));
}

std::uint16_t read_u16(const std::uint8_t* data) {
  return static_cast<std::uint16_t>((static_cast<std::uint16_t>(data[0]) << 8) |
                                    static_cast<std::uint16_t>(data[1]));
}

std::uint32_t read_u32(const std::uint8_t* data) {
  return (static_cast<std::uint32_t>(data[0]) << 24) |
         (static_cast<std::uint32_t>(data[1]) << 16) |
         (static_cast<std::uint32_t>(data[2]) << 8) |
         static_cast<std::uint32_t>(data[3]);
}

std::uint64_t read_u48(const std::uint8_t* data) {
  std::uint64_t value = 0;
  for (std::size_t i = 0; i < 6; ++i) {
    value = (value << 8) | static_cast<std::uint64_t>(data[i]);
  }
  return value;
}

std::uint64_t read_u64(const std::uint8_t* data) {
  return (static_cast<std::uint64_t>(read_u32(data)) << 32) |
         static_cast<std::uint64_t>(read_u32(data + 4));
}

template <std::size_t N>
void read_chars(const std::uint8_t* data, std::array<char, N>& output) {
  std::memcpy(output.data(), data, N);
}

ItchMessage parse_known_message(const std::uint8_t* data,
                                std::uint16_t size,
                                std::uint64_t record_offset,
                                std::uint64_t record_index) {
  ItchMessage message;
  message.type = static_cast<char>(data[0]);
  message.known = true;
  message.message_length = size;
  message.stock_locate = read_u16(data + 1);
  message.tracking_number = read_u16(data + 3);
  message.timestamp = read_u48(data + 5);
  message.record_offset = record_offset;
  message.record_index = record_index;

  switch (message.type) {
    case 'S':
      message.event_code = static_cast<char>(data[11]);
      break;
    case 'R':
      read_chars(data + 11, message.stock);
      message.market_category = static_cast<char>(data[19]);
      message.financial_status_indicator = static_cast<char>(data[20]);
      message.round_lot_size = read_u32(data + 21);
      message.round_lots_only = static_cast<char>(data[25]);
      message.issue_classification = static_cast<char>(data[26]);
      read_chars(data + 27, message.issue_sub_type);
      message.authenticity = static_cast<char>(data[29]);
      message.short_sale_threshold_indicator = static_cast<char>(data[30]);
      message.ipo_flag = static_cast<char>(data[31]);
      message.luld_reference_price_tier = static_cast<char>(data[32]);
      message.etp_flag = static_cast<char>(data[33]);
      message.etp_leverage_factor = read_u32(data + 34);
      message.inverse_indicator = static_cast<char>(data[38]);
      break;
    case 'H':
      read_chars(data + 11, message.stock);
      message.trading_state = static_cast<char>(data[19]);
      message.reserved = static_cast<char>(data[20]);
      read_chars(data + 21, message.reason);
      break;
    case 'Y':
      read_chars(data + 11, message.stock);
      message.reg_sho_action = static_cast<char>(data[19]);
      break;
    case 'L':
      read_chars(data + 11, message.mpid);
      read_chars(data + 15, message.stock);
      message.primary_market_maker = static_cast<char>(data[23]);
      message.market_maker_mode = static_cast<char>(data[24]);
      message.market_participant_state = static_cast<char>(data[25]);
      break;
    case 'V':
      message.level1 = read_u64(data + 11);
      message.level2 = read_u64(data + 19);
      message.level3 = read_u64(data + 27);
      break;
    case 'W':
      message.breached_level = static_cast<char>(data[11]);
      break;
    case 'K':
      read_chars(data + 11, message.stock);
      message.ipo_release_time = read_u32(data + 19);
      message.ipo_release_qualifier = static_cast<char>(data[23]);
      message.ipo_price = read_u32(data + 24);
      break;
    case 'J':
      read_chars(data + 11, message.stock);
      message.auction_collar_reference_price = read_u32(data + 19);
      message.upper_auction_collar_price = read_u32(data + 23);
      message.lower_auction_collar_price = read_u32(data + 27);
      message.auction_collar_extension = read_u32(data + 31);
      break;
    case 'h':
      read_chars(data + 11, message.stock);
      message.market_code = static_cast<char>(data[19]);
      message.operational_halt_action = static_cast<char>(data[20]);
      break;
    case 'A':
    case 'F':
      message.order_reference = read_u64(data + 11);
      message.buy_sell_indicator = static_cast<char>(data[19]);
      message.shares = read_u32(data + 20);
      read_chars(data + 24, message.stock);
      message.price = read_u32(data + 32);
      if (message.type == 'F') {
        read_chars(data + 36, message.attribution);
      }
      break;
    case 'E':
      message.order_reference = read_u64(data + 11);
      message.executed_shares = read_u32(data + 19);
      message.match_number = read_u64(data + 23);
      break;
    case 'C':
      message.order_reference = read_u64(data + 11);
      message.executed_shares = read_u32(data + 19);
      message.match_number = read_u64(data + 23);
      message.printable = static_cast<char>(data[31]);
      message.execution_price = read_u32(data + 32);
      break;
    case 'X':
      message.order_reference = read_u64(data + 11);
      message.canceled_shares = read_u32(data + 19);
      break;
    case 'D':
      message.order_reference = read_u64(data + 11);
      break;
    case 'U':
      message.order_reference = read_u64(data + 11);
      message.new_order_reference = read_u64(data + 19);
      message.shares = read_u32(data + 27);
      message.price = read_u32(data + 31);
      break;
    case 'P':
      message.order_reference = read_u64(data + 11);
      message.buy_sell_indicator = static_cast<char>(data[19]);
      message.shares = read_u32(data + 20);
      read_chars(data + 24, message.stock);
      message.price = read_u32(data + 32);
      message.match_number = read_u64(data + 36);
      break;
    case 'Q':
      message.shares = read_u64(data + 11);
      read_chars(data + 19, message.stock);
      message.cross_price = read_u32(data + 27);
      message.match_number = read_u64(data + 31);
      message.cross_type = static_cast<char>(data[39]);
      break;
    case 'B':
      message.match_number = read_u64(data + 11);
      break;
    case 'I':
      message.paired_shares = read_u64(data + 11);
      message.imbalance_shares = read_u64(data + 19);
      message.imbalance_direction = static_cast<char>(data[27]);
      read_chars(data + 28, message.stock);
      message.far_price = read_u32(data + 36);
      message.near_price = read_u32(data + 40);
      message.current_reference_price = read_u32(data + 44);
      message.cross_type = static_cast<char>(data[48]);
      message.price_variation_indicator = static_cast<char>(data[49]);
      break;
    case 'N':
      read_chars(data + 11, message.stock);
      message.interest_flag = static_cast<char>(data[19]);
      break;
    case 'O':
      read_chars(data + 11, message.stock);
      message.open_eligibility_status = static_cast<char>(data[19]);
      message.minimum_allowable_price = read_u32(data + 20);
      message.maximum_allowable_price = read_u32(data + 24);
      message.near_execution_price = read_u32(data + 28);
      message.near_execution_time = read_u64(data + 32);
      message.lower_price_range_collar = read_u32(data + 40);
      message.upper_price_range_collar = read_u32(data + 44);
      break;
    default:
      break;
  }
  return message;
}

Side parse_side(char value) {
  if (value == 'B') {
    return Side::Buy;
  }
  if (value == 'S') {
    return Side::Sell;
  }
  return Side::Unknown;
}

}  // namespace

std::uint64_t ItchStats::count(char type) const {
  return type_counts[byte_value(type)];
}

std::uint64_t ItchStats::length_errors_for(char type) const {
  return length_error_counts[byte_value(type)];
}

ItchParser::ItchParser(MessageCallback message_callback,
                       EventCallback event_callback,
                       ErrorCallback error_callback)
    : message_callback_(std::move(message_callback)),
      event_callback_(std::move(event_callback)),
      error_callback_(std::move(error_callback)) {}

std::size_t ItchParser::expected_message_size(char type) {
  switch (type) {
    case 'S':
    case 'W':
      return 12;
    case 'Y':
    case 'N':
      return 20;
    case 'h':
      return 21;
    case 'H':
      return 25;
    case 'L':
      return 26;
    case 'K':
      return 28;
    case 'R':
      return 39;
    case 'V':
    case 'J':
    case 'U':
      return 35;
    case 'A':
    case 'C':
      return 36;
    case 'F':
    case 'Q':
      return 40;
    case 'E':
      return 31;
    case 'X':
      return 23;
    case 'D':
    case 'B':
      return 19;
    case 'P':
      return 44;
    case 'I':
      return 50;
    case 'O':
      return 48;
    default:
      return 0;
  }
}

std::size_t ItchParser::feed(const void* data, std::size_t size) {
  if (data == nullptr || size == 0) {
    return 0;
  }
  const auto* bytes = static_cast<const std::uint8_t*>(data);
  std::size_t offset = 0;

  while (offset < size && !limit_reached()) {
    if (!has_length_) {
      if (prefix_size_ == 0) {
        frame_offset_ = stats_.bytes_consumed;
      }
      prefix_[prefix_size_++] = bytes[offset++];
      ++stats_.bytes_consumed;
      if (prefix_size_ < 2) {
        continue;
      }
      declared_size_ = read_u16(prefix_.data());
      has_length_ = true;
      if (declared_size_ == 0) {
        process_payload(nullptr, 0, frame_offset_, stats_.records);
        clear_frame();
      }
      continue;
    }

    const std::size_t remaining = size - offset;
    if (payload_.empty() && remaining >= declared_size_) {
      offset += declared_size_;
      stats_.bytes_consumed += declared_size_;
      process_payload(bytes + offset - declared_size_, declared_size_,
                      frame_offset_, stats_.records);
      clear_frame();
      continue;
    }

    const std::size_t needed = declared_size_ - payload_.size();
    const std::size_t copied = std::min(needed, remaining);
    if (payload_.empty()) {
      payload_.reserve(declared_size_);
    }
    payload_.insert(payload_.end(), bytes + offset, bytes + offset + copied);
    offset += copied;
    stats_.bytes_consumed += copied;
    if (payload_.size() == declared_size_) {
      process_payload(payload_.data(), declared_size_, frame_offset_,
                      stats_.records);
      clear_frame();
    }
  }
  return offset;
}

bool ItchParser::finish() {
  const std::size_t available = prefix_size_ + payload_.size();
  if (available == 0) {
    return true;
  }

  const char type = payload_.empty() ? 0 : static_cast<char>(payload_[0]);
  ItchError error;
  error.code = ItchErrorCode::TruncatedFrame;
  error.type = type;
  error.expected_length = type == 0
                              ? 0
                              : static_cast<std::uint16_t>(expected_message_size(type));
  error.declared_length = has_length_ ? declared_size_ : 0;
  error.record_offset = frame_offset_;
  error.record_index = stats_.records;
  error.available_bytes = available;
  ++stats_.truncated_frames;
  stats_.trailing_bytes = available;
  if (error_callback_) {
    error_callback_(error);
  }
  clear_frame();
  return false;
}

void ItchParser::reset() {
  stats_ = ItchStats{};
  frame_offset_ = 0;
  clear_frame();
}

void ItchParser::set_record_limit(std::uint64_t limit) {
  record_limit_ = limit;
}

bool ItchParser::limit_reached() const {
  return record_limit_ != 0 && stats_.records >= record_limit_;
}

std::size_t ItchParser::buffered_bytes() const {
  return prefix_size_ + payload_.size();
}

const ItchStats& ItchParser::stats() const {
  return stats_;
}

void ItchParser::process_payload(const std::uint8_t* payload,
                                 std::uint16_t size,
                                 std::uint64_t record_offset,
                                 std::uint64_t record_index) {
  ++stats_.records;
  if (size == 0) {
    ++stats_.length_errors;
    ++stats_.length_error_counts[0];
    ItchError error;
    error.code = ItchErrorCode::InvalidLength;
    error.record_offset = record_offset;
    error.record_index = record_index;
    error.available_bytes = 2;
    if (error_callback_) {
      error_callback_(error);
    }
    return;
  }

  const char type = static_cast<char>(payload[0]);
  ++stats_.type_counts[byte_value(type)];
  const std::size_t expected = expected_message_size(type);
  if (expected != 0 && size != expected) {
    ++stats_.length_errors;
    ++stats_.length_error_counts[byte_value(type)];
    ItchError error;
    error.code = ItchErrorCode::InvalidLength;
    error.type = type;
    error.expected_length = static_cast<std::uint16_t>(expected);
    error.declared_length = size;
    error.record_offset = record_offset;
    error.record_index = record_index;
    error.available_bytes = size + 2;
    if (error_callback_) {
      error_callback_(error);
    }
    return;
  }

  ItchMessage message;
  if (expected == 0) {
    ++stats_.unknown_messages;
    message.type = type;
    message.message_length = size;
    message.record_offset = record_offset;
    message.record_index = record_index;
  } else {
    ++stats_.messages;
    message = parse_known_message(payload, size, record_offset, record_index);
  }

  if (message_callback_) {
    message_callback_(message);
  }
  if (message.known && event_callback_) {
    MarketEvent event;
    if (project_itch_message(message, event)) {
      event_callback_(event);
    }
  }
}

void ItchParser::clear_frame() {
  prefix_size_ = 0;
  declared_size_ = 0;
  has_length_ = false;
  payload_.clear();
}

namespace {
// Immutable default-constructed event. Assigning from it is equivalent to
// `event = MarketEvent{}` but skips building a fresh 1 KiB temporary for every
// message on the parse hot path.
const MarketEvent kEventDefaults{};
}  // namespace

bool project_itch_message(const ItchMessage& message, MarketEvent& event) {
  const std::size_t expected = ItchParser::expected_message_size(message.type);
  if (!message.known || expected == 0 || message.message_length != expected) {
    return false;
  }

  event = kEventDefaults;
  event.protocol = Protocol::Itch;
  event.kind = EventKind::InstrumentState;
  event.continuity = Continuity::Strict;
  event.session_state = SessionState::Streaming;
  event.instrument_id = message.stock_locate;
  event.local_sequence = message.record_index;
  event.exchange_time_ns = static_cast<std::int64_t>(message.timestamp);
  event.record_offset = message.record_offset;
  event.record_index = message.record_index;
  event.order_reference = message.order_reference;
  event.new_order_reference = message.new_order_reference;
  event.tracking_number = message.tracking_number;
  event.stock_locate = message.stock_locate;

  switch (message.type) {
    case 'S':
      event.kind = EventKind::Session;
      event.state_code = message.event_code;
      if (message.event_code == 'O') {
        event.session_state = SessionState::Synchronizing;
      } else if (message.event_code == 'M' || message.event_code == 'E' ||
                 message.event_code == 'C') {
        event.session_state = SessionState::Closed;
      }
      break;
    case 'R':
      event.state_code = message.market_category;
      event.entry_type = message.financial_status_indicator;
      break;
    case 'H':
      event.state_code = message.trading_state;
      event.entry_type = message.reserved;
      std::copy(message.reason.begin(), message.reason.end(), event.flags_code);
      break;
    case 'Y':
      event.state_code = message.reg_sho_action;
      break;
    case 'L':
      event.state_code = message.market_participant_state;
      event.entry_type = message.market_maker_mode;
      event.flags_code[0] = message.primary_market_maker;
      break;
    case 'V':
      event.price_scale = 100000000;
      break;
    case 'W':
      event.state_code = message.breached_level;
      break;
    case 'K':
      event.state_code = message.ipo_release_qualifier;
      event.last_price = message.ipo_price;
      break;
    case 'J':
      event.last_price = message.auction_collar_reference_price;
      event.upper_limit_price = message.upper_auction_collar_price;
      event.lower_limit_price = message.lower_auction_collar_price;
      break;
    case 'h':
      event.state_code = message.operational_halt_action;
      event.entry_type = message.market_code;
      break;
    case 'O':
      event.state_code = message.open_eligibility_status;
      event.last_price = message.near_execution_price;
      event.lower_limit_price = message.minimum_allowable_price;
      event.upper_limit_price = message.maximum_allowable_price;
      break;
    case 'A':
    case 'F':
      event.kind = EventKind::Order;
      event.order_action = OrderAction::Add;
      event.side = parse_side(message.buy_sell_indicator);
      event.order_price = message.price;
      event.order_quantity = static_cast<std::int64_t>(message.shares);
      break;
    case 'E':
    case 'C':
      event.kind = EventKind::Order;
      event.order_action = OrderAction::Execute;
      event.order_quantity = message.executed_shares;
      event.trade_quantity = message.executed_shares;
      if (message.type == 'C') {
        event.order_price = message.execution_price;
        event.trade_price = message.execution_price;
        event.state_code = message.printable;
      }
      break;
    case 'X':
      event.kind = EventKind::Order;
      event.order_action = OrderAction::Cancel;
      event.order_quantity = message.canceled_shares;
      break;
    case 'D':
      event.kind = EventKind::Order;
      event.order_action = OrderAction::Delete;
      break;
    case 'U':
      event.kind = EventKind::Order;
      event.order_action = OrderAction::Replace;
      event.order_price = message.price;
      event.order_quantity = static_cast<std::int64_t>(message.shares);
      break;
    case 'P':
      event.kind = EventKind::Trade;
      event.side = parse_side(message.buy_sell_indicator);
      event.last_price = message.price;
      event.trade_price = message.price;
      event.trade_quantity = static_cast<std::int64_t>(message.shares);
      break;
    case 'Q':
      event.kind = EventKind::Trade;
      event.last_price = message.cross_price;
      event.trade_price = message.cross_price;
      event.trade_quantity = static_cast<std::int64_t>(message.shares);
      event.state_code = message.cross_type;
      break;
    case 'B':
      event.kind = EventKind::Trade;
      event.state_code = 'B';
      break;
    case 'I':
      event.kind = EventKind::Quote;
      event.side = parse_side(message.imbalance_direction);
      event.last_price = message.current_reference_price;
      event.total_volume = static_cast<std::int64_t>(message.paired_shares);
      event.state_code = message.cross_type;
      event.entry_type = message.price_variation_indicator;
      break;
    case 'N':
      event.state_code = message.interest_flag;
      event.side = parse_side(message.interest_flag);
      break;
    default:
      break;
  }
  return true;
}

ItchScanSummary scan_itch_file(const std::string& path,
                               std::uint64_t record_limit,
                               ItchParser::MessageCallback message_callback,
                               ItchParser::EventCallback event_callback,
                               ItchParser::ErrorCallback error_callback) {
  ItchScanSummary summary;
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    summary.error = "open_failed";
    return summary;
  }

  ItchParser::EventCallback counting_event_callback =
      [&summary, &event_callback](const MarketEvent& event) {
        ++summary.events;
        if (event_callback) {
          event_callback(event);
        }
      };
  ItchParser parser(std::move(message_callback), std::move(counting_event_callback),
                    std::move(error_callback));
  parser.set_record_limit(record_limit);
  std::vector<std::uint8_t> buffer(kItchScanBufferSize);

  while (!parser.limit_reached()) {
    input.read(reinterpret_cast<char*>(buffer.data()),
               static_cast<std::streamsize>(buffer.size()));
    const std::streamsize count = input.gcount();
    if (count > 0) {
      summary.bytes_read += static_cast<std::uint64_t>(count);
      parser.feed(buffer.data(), static_cast<std::size_t>(count));
    }
    if (input.bad()) {
      summary.error = "read_failed";
      break;
    }
    if (count == 0) {
      break;
    }
  }

  summary.limit_reached = parser.limit_reached();
  if (summary.error.empty() && !summary.limit_reached && !parser.finish()) {
    summary.error = "truncated_frame";
  }
  summary.stats = parser.stats();
  summary.ok = summary.error.empty();
  summary.complete = summary.ok && !summary.limit_reached;
  return summary;
}

}  // namespace md
