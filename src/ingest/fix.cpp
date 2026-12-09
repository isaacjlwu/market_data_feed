#include "market/ingest/fix.h"

#include "DataDictionary.h"
#include "Message.h"

#include <algorithm>
#include <chrono>
#include <limits>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace md {

std::uint64_t FixStats::count(std::string_view type) const {
  const auto it = type_counts.find(type);
  return it == type_counts.end() ? 0 : it->second;
}

namespace {

constexpr char kSoh = '\x01';
const std::string kBegin = std::string("8=FIX.4.4") + kSoh;

class MappingError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

class DictionaryError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

std::string extract_msg_type(const std::string& raw) {
  const std::string marker = std::string(1, kSoh) + "35=";
  const auto pos = raw.find(marker);
  if (pos == std::string::npos) {
    return {};
  }
  const auto begin = pos + marker.size();
  const auto end = raw.find(kSoh, begin);
  return end == std::string::npos ? std::string{} : raw.substr(begin, end - begin);
}

bool parse_u64(std::string_view text, std::uint64_t& value) {
  if (text.empty()) {
    return false;
  }
  std::uint64_t result = 0;
  for (const char c : text) {
    if (c < '0' || c > '9') {
      return false;
    }
    const auto digit = static_cast<unsigned>(c - '0');
    if (result > (std::numeric_limits<std::uint64_t>::max() - digit) / 10) {
      return false;
    }
    result = result * 10 + digit;
  }
  value = result;
  return true;
}

bool all_digits(std::string_view text) {
  return !text.empty() &&
         std::all_of(text.begin(), text.end(), [](char c) { return c >= '0' && c <= '9'; });
}

std::string multiply_decimal(std::string digits, std::uint32_t scale) {
  std::uint64_t carry = 0;
  for (auto it = digits.rbegin(); it != digits.rend(); ++it) {
    const std::uint64_t product = static_cast<unsigned>(*it - '0') *
                                      static_cast<std::uint64_t>(scale) +
                                  carry;
    *it = static_cast<char>('0' + product % 10);
    carry = product / 10;
  }
  while (carry != 0) {
    digits.insert(digits.begin(), static_cast<char>('0' + carry % 10));
    carry /= 10;
  }
  return digits;
}

bool parse_magnitude(std::string_view digits, bool negative, std::int64_t& value) {
  const std::uint64_t limit = negative
                                  ? static_cast<std::uint64_t>(
                                        std::numeric_limits<std::int64_t>::max()) +
                                        1
                                  : static_cast<std::uint64_t>(
                                        std::numeric_limits<std::int64_t>::max());
  std::uint64_t result = 0;
  for (const char c : digits) {
    const auto digit = static_cast<unsigned>(c - '0');
    if (result > (limit - digit) / 10) {
      return false;
    }
    result = result * 10 + digit;
  }
  if (negative) {
    value = result == limit ? std::numeric_limits<std::int64_t>::min()
                            : -static_cast<std::int64_t>(result);
  } else {
    value = static_cast<std::int64_t>(result);
  }
  return true;
}

bool scaled_decimal(std::string_view text, std::uint32_t scale, std::int64_t& value) {
  if (text.empty() || scale == 0) {
    return false;
  }
  bool negative = false;
  if (text.front() == '+' || text.front() == '-') {
    negative = text.front() == '-';
    text.remove_prefix(1);
  }
  if (text.empty()) {
    return false;
  }

  const auto dot = text.find('.');
  if (dot != std::string_view::npos && text.find('.', dot + 1) != std::string_view::npos) {
    return false;
  }
  const auto integer_size = dot == std::string_view::npos ? text.size() : dot;
  const auto fraction_size = dot == std::string_view::npos ? 0 : text.size() - dot - 1;
  if (integer_size + fraction_size == 0) {
    return false;
  }

  std::string digits;
  digits.reserve(integer_size + fraction_size);
  for (std::size_t i = 0; i < text.size(); ++i) {
    if (i == dot) {
      continue;
    }
    if (text[i] < '0' || text[i] > '9') {
      return false;
    }
    digits.push_back(text[i]);
  }
  const auto nonzero = digits.find_first_not_of('0');
  if (nonzero == std::string::npos) {
    value = 0;
    return true;
  }
  digits.erase(0, nonzero);
  digits = multiply_decimal(std::move(digits), scale);
  if (digits.size() <= fraction_size) {
    return false;
  }
  const auto integer_end = digits.size() - fraction_size;
  if (std::any_of(digits.begin() + integer_end, digits.end(),
                  [](char c) { return c != '0'; })) {
    return false;
  }
  digits.erase(integer_end);
  return parse_magnitude(digits, negative, value);
}

bool optional_field(const FIX::FieldMap& map, int tag, std::string& value) {
  if (!map.isSetField(tag)) {
    return false;
  }
  value = map.getField(tag);
  return true;
}

std::int64_t required_sequence(const FIX::Message& message) {
  std::uint64_t sequence = 0;
  if (!message.getHeader().isSetField(34) ||
      !parse_u64(message.getHeader().getField(34), sequence) ||
      sequence > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
    throw MappingError("invalid MsgSeqNum(34)");
  }
  return static_cast<std::int64_t>(sequence);
}

std::int64_t sending_time_ns(const FIX::Message& message) {
  if (!message.getHeader().isSetField(52)) {
    return kUnavailableSequence;
  }
  const auto& field = message.getHeader().getField<FIX::SendingTime>();
  const FIX::UtcTimeStamp timestamp = field.getValue();
  const std::int64_t days = static_cast<std::int64_t>(timestamp.getJulianDate()) - 2440588;
  const std::int64_t seconds = days * 86400 + timestamp.getHour() * 3600 +
                               timestamp.getMinute() * 60 + timestamp.getSecond();
  return seconds * 1000000000LL + timestamp.getNanosecond();
}

MarketEvent base_event(const FIX::Message& message, std::uint64_t frame_index,
                       std::uint64_t record_offset, std::int64_t receive_time_ns) {
  MarketEvent event;
  event.protocol = Protocol::Fix;
  event.source_sequence = required_sequence(message);
  event.exchange_time_ns = sending_time_ns(message);
  event.receive_time_ns = receive_time_ns;
  event.record_offset = record_offset;
  event.record_index = frame_index;
  std::string poss_dup;
  if (optional_field(message.getHeader(), 43, poss_dup) && poss_dup == "Y") {
    event.flags |= kFixPossDupFlag;
  }
  return event;
}

void assign_numeric_reference(const FIX::FieldMap& entry, int tag, MarketEvent& event) {
  std::string text;
  if (!optional_field(entry, tag, text) || event.order_reference != 0) {
    return;
  }
  if (!all_digits(text)) {
    return;
  }
  std::uint64_t reference = 0;
  if (!parse_u64(text, reference)) {
    throw MappingError("numeric order reference overflows uint64");
  }
  event.order_reference = reference;
}

MarketEvent project_entry(const FIX::FieldMap& entry, const InstrumentMetadata& instrument,
                          const MarketEvent& base, bool incremental) {
  std::string symbol;
  if (!optional_field(entry, 55, symbol) && incremental) {
    throw MappingError("MDIncGrp entry is missing Symbol(55)");
  }
  std::string type_text;
  if (!optional_field(entry, 269, type_text) || type_text.size() != 1) {
    if (incremental) {
      throw MappingError("MDIncGrp entry is missing MDEntryType(269)");
    }
    throw DictionaryError("MDFullGrp entry is missing MDEntryType(269)");
  }
  const std::string_view valid_types = "0123456789ABC";
  if (valid_types.find(type_text[0]) == std::string_view::npos) {
    throw DictionaryError("invalid MDEntryType(269) value");
  }

  std::int64_t price = 0;
  std::int64_t quantity = 0;
  std::string value;
  if (optional_field(entry, 270, value) &&
      !scaled_decimal(value, instrument.price_scale, price)) {
    throw MappingError("MDEntryPx(270) cannot be represented at the instrument price scale");
  }
  if (optional_field(entry, 271, value) &&
      !scaled_decimal(value, instrument.quantity_scale, quantity)) {
    throw MappingError("MDEntrySize(271) cannot be represented at the instrument quantity scale");
  }

  MarketEvent event = base;
  event.instrument_id = instrument.id;
  event.price_scale = instrument.price_scale;
  event.quantity_scale = instrument.quantity_scale;
  event.entry_type = type_text[0];
  event.continuity = incremental ? Continuity::Strict : Continuity::Session;
  event.session_state = SessionState::Streaming;

  if (incremental) {
    std::string action;
    if (!optional_field(entry, 279, action) || action.size() != 1) {
      throw MappingError("MDIncGrp entry is missing MDUpdateAction(279)");
    }
    switch (action[0]) {
      case '0':
        event.update_action = UpdateAction::New;
        break;
      case '1':
        event.update_action = UpdateAction::Change;
        break;
      case '2':
        event.update_action = UpdateAction::Delete;
        break;
      default:
        throw DictionaryError("invalid MDUpdateAction(279) value");
    }
    event.order_price = price;
    event.order_quantity = quantity;
    assign_numeric_reference(entry, 278, event);
    assign_numeric_reference(entry, 280, event);
  } else {
    event.update_action = UpdateAction::New;
    assign_numeric_reference(entry, 299, event);
    assign_numeric_reference(entry, 37, event);
  }

  if (type_text[0] == '2') {
    event.kind = EventKind::Trade;
    event.last_price = price;
    event.trade_price = price;
    event.trade_quantity = quantity;
    return event;
  }

  event.kind = incremental ? EventKind::OrderBookDelta : EventKind::Quote;
  if (type_text[0] == '0') {
    event.side = Side::Buy;
    event.depth = 1;
    event.bid_prices[0] = price;
    event.bid_quantities[0] = quantity;
  } else if (type_text[0] == '1') {
    event.side = Side::Sell;
    event.depth = 1;
    event.ask_prices[0] = price;
    event.ask_quantities[0] = quantity;
  } else {
    event.last_price = price;
    event.order_price = price;
    event.order_quantity = quantity;
  }
  return event;
}

std::vector<MarketEvent> project_market_data(
    const FIX::Message& message, const InstrumentRegistry& registry,
    const MarketEvent& base, bool incremental) {
  std::vector<MarketEvent> events;
  const auto count = message.groupCount(268);
  events.reserve(count);

  std::string top_symbol;
  std::string top_exchange;
  const InstrumentMetadata* top_instrument = nullptr;
  if (!incremental) {
    if (!optional_field(message, 55, top_symbol)) {
      throw DictionaryError("MarketDataSnapshotFullRefresh is missing Symbol(55)");
    }
    optional_field(message, 207, top_exchange);
    top_instrument = registry.find(top_exchange, top_symbol);
    if (top_instrument == nullptr) {
      throw MappingError("unknown instrument " + top_exchange + "." + top_symbol);
    }
  }

  for (std::size_t index = 1; index <= count; ++index) {
    const FIX::FieldMap& entry = message.getGroupRef(index, 268);
    if (incremental) {
      std::string symbol;
      std::string exchange;
      if (!optional_field(entry, 55, symbol)) {
        throw MappingError("MDIncGrp entry is missing Symbol(55)");
      }
      optional_field(entry, 207, exchange);
      const auto* instrument = registry.find(exchange, symbol);
      if (instrument == nullptr) {
        throw MappingError("unknown instrument " + exchange + "." + symbol);
      }
      events.push_back(project_entry(entry, *instrument, base, true));
    } else {
      events.push_back(project_entry(entry, *top_instrument, base, false));
    }
  }
  return events;
}

MarketEvent project_admin(const FIX::Message&, const MarketEvent& base,
                          const std::string& type) {
  MarketEvent event = base;
  event.continuity = type == "0" ? Continuity::HeartbeatOnly : Continuity::Session;
  if (type == "A") {
    event.kind = EventKind::Session;
    event.session_state = SessionState::Synchronizing;
  } else if (type == "0") {
    event.kind = EventKind::Heartbeat;
    event.session_state = SessionState::Streaming;
  } else if (type == "1") {
    event.kind = EventKind::Session;
    event.session_state = SessionState::Streaming;
  } else if (type == "5") {
    event.kind = EventKind::Session;
    event.session_state = SessionState::Closed;
  } else {
    throw MappingError("unsupported administrative message");
  }
  return event;
}

}  // namespace

class FixDecoder::Impl {
 public:
  Impl(const InstrumentRegistry& registry, const std::string& dictionary_path,
       EventCallback event_callback, ErrorCallback error_callback)
      : registry_(registry),
        dictionary_(dictionary_path),
        event_callback_(std::move(event_callback)),
        error_callback_(std::move(error_callback)) {}

  std::size_t feed(const void* data, std::size_t size) {
    if (data == nullptr || size == 0) {
      return 0;
    }
    buffer_.append(static_cast<const char*>(data), size);
    stats_.bytes += size;
    process();
    return size;
  }

  bool finish() {
    if (buffer_.empty()) {
      return true;
    }
    stats_.trailing = buffer_.size();
    report(FixErrorCode::TruncatedFrame, "truncated FIX frame", extract_msg_type(buffer_),
           kUnavailableSequence);
    base_offset_ += buffer_.size();
    buffer_.clear();
    ++frame_index_;
    return false;
  }

  void reset() {
    stats_ = FixStats{};
    buffer_.clear();
    base_offset_ = 0;
    frame_index_ = 0;
  }

  std::size_t buffered_bytes() const { return buffer_.size(); }
  const FixStats& stats() const { return stats_; }

 private:
  void report(FixErrorCode code, std::string detail, std::string type,
              std::int64_t sequence) {
    ++stats_.rejected;
    switch (code) {
      case FixErrorCode::Parse:
        ++stats_.parse;
        break;
      case FixErrorCode::Dictionary:
        ++stats_.dictionary;
        break;
      case FixErrorCode::Mapping:
        ++stats_.mapping;
        break;
      case FixErrorCode::UnknownMessage:
        ++stats_.unknown;
        break;
      case FixErrorCode::TruncatedFrame:
        ++stats_.truncated;
        break;
    }
    if (error_callback_) {
      FixError error;
      error.code = code;
      error.detail = std::move(detail);
      error.msg_type = std::move(type);
      error.frame_index = frame_index_;
      error.source_sequence = sequence;
      error_callback_(error);
    }
  }

  void discard(std::size_t size) {
    buffer_.erase(0, size);
    base_offset_ += size;
  }

  void discard_invalid_header(const std::string& detail) {
    report(FixErrorCode::Parse, detail, extract_msg_type(buffer_), kUnavailableSequence);
    ++frame_index_;
    const auto next = buffer_.find(kBegin, 1);
    if (next != std::string::npos) {
      discard(next);
      return;
    }
    std::size_t keep = 0;
    const auto maximum = std::min(buffer_.size(), kBegin.size() - 1);
    for (std::size_t size = 1; size <= maximum; ++size) {
      if (buffer_.compare(buffer_.size() - size, size, kBegin, 0, size) == 0) {
        keep = size;
      }
    }
    discard(buffer_.size() - keep);
  }

  void process() {
    while (!buffer_.empty()) {
      if (buffer_.size() < kBegin.size()) {
        if (kBegin.compare(0, buffer_.size(), buffer_) == 0) {
          return;
        }
      } else if (buffer_.compare(0, kBegin.size(), kBegin) == 0) {
        // A complete BeginString prefix; continue to BodyLength below.
      } else {
        // A different, complete BeginString is invalid rather than a partial frame.
      }

      if (buffer_.compare(0, std::min(buffer_.size(), kBegin.size()), kBegin, 0,
                          std::min(buffer_.size(), kBegin.size())) != 0) {
        const auto next = buffer_.find(kBegin, 1);
        if (next != std::string::npos) {
          report(FixErrorCode::Parse, "discarding bytes before FIX BeginString", {},
                 kUnavailableSequence);
          discard(next);
          continue;
        }
        std::size_t keep = 0;
        const auto maximum = std::min(buffer_.size(), kBegin.size() - 1);
        for (std::size_t size = 1; size <= maximum; ++size) {
          if (buffer_.compare(buffer_.size() - size, size, kBegin, 0, size) == 0) {
            keep = size;
          }
        }
        const auto dropped = buffer_.size() - keep;
        if (dropped != 0) {
          report(FixErrorCode::Parse, "invalid FIX BeginString", {}, kUnavailableSequence);
          discard(dropped);
        }
        return;
      }

      if (buffer_.size() < kBegin.size()) {
        return;
      }
      const auto length_begin = kBegin.size();
      if (buffer_.size() - length_begin < 3) {
        return;
      }
      if (buffer_.compare(length_begin, 2, "9=") != 0) {
        discard_invalid_header("BodyLength(9) does not follow BeginString(8)");
        continue;
      }
      const auto value_begin = length_begin + 2;
      const auto delimiter = buffer_.find(kSoh, value_begin);
      if (delimiter == std::string::npos) {
        if (buffer_.find(kBegin, 1) != std::string::npos ||
            buffer_.size() - value_begin > 20) {
          discard_invalid_header("unterminated BodyLength(9)");
          continue;
        }
        return;
      }
      const std::string_view length_text(buffer_.data() + value_begin,
                                         delimiter - value_begin);
      std::uint64_t body_length = 0;
      if (!parse_u64(length_text, body_length) ||
          body_length > std::numeric_limits<std::size_t>::max() - delimiter - 8) {
        discard_invalid_header("invalid BodyLength(9)");
        continue;
      }
      const auto body_begin = delimiter + 1;
      const auto trailer_begin = body_begin + static_cast<std::size_t>(body_length);
      if (trailer_begin > std::numeric_limits<std::size_t>::max() - 7) {
        discard_invalid_header("BodyLength(9) overflows frame size");
        continue;
      }
      const auto frame_size = trailer_begin + 7;
      if (buffer_.size() < frame_size) {
        const auto next = buffer_.find(kBegin, 1);
        if (next != std::string::npos) {
          report(FixErrorCode::Parse, "next BeginString found inside an incomplete frame",
                 extract_msg_type(buffer_), kUnavailableSequence);
          ++frame_index_;
          discard(next);
          continue;
        }
        return;
      }

      const auto next = buffer_.find(kBegin, 1);
      if (next != std::string::npos && next < frame_size) {
        report(FixErrorCode::Parse, "next BeginString found inside a frame",
               extract_msg_type(buffer_), kUnavailableSequence);
        ++frame_index_;
        discard(next);
        continue;
      }

      std::string raw = buffer_.substr(0, frame_size);
      const auto record_offset = base_offset_;
      if (buffer_.compare(trailer_begin, 3, "10=") != 0) {
        // Let QuickFIX diagnose the malformed frame, but do not consume a partial
        // BeginString belonging to the following frame when BodyLength is wrong.
        process_frame(raw, record_offset);
        ++frame_index_;
        std::size_t keep = 0;
        const auto maximum = std::min(raw.size(), kBegin.size() - 1);
        for (std::size_t size = 1; size <= maximum; ++size) {
          if (raw.compare(raw.size() - size, size, kBegin, 0, size) == 0) {
            keep = size;
          }
        }
        discard(frame_size - keep);
        continue;
      }
      discard(frame_size);
      process_frame(raw, record_offset);
      ++frame_index_;
    }
  }

  void process_frame(const std::string& raw, std::uint64_t record_offset) {
    const std::string type = extract_msg_type(raw);
    if (!type.empty()) {
      ++stats_.type_counts[type];
    }
    std::int64_t error_sequence = kUnavailableSequence;
    bool emitting = false;
    try {
      FIX::Message message(raw, dictionary_, true);
      if (message.getHeader().isSetField(34)) {
        std::uint64_t parsed = 0;
        if (parse_u64(message.getHeader().getField(34), parsed) &&
            parsed <= static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
          error_sequence = static_cast<std::int64_t>(parsed);
        }
      }

      try {
        dictionary_.validate(message);
      } catch (const FIX::Exception& error) {
        if (type != "W" && type != "X" && type != "A" && type != "0" && type != "1" &&
            type != "5") {
          report(FixErrorCode::UnknownMessage, error.what(), type, error_sequence);
        } else {
          report(FixErrorCode::Dictionary, error.what(), type, error_sequence);
        }
        return;
      }

      if (type != "W" && type != "X" && type != "A" && type != "0" && type != "1" &&
          type != "5") {
        report(FixErrorCode::UnknownMessage, "unsupported MsgType(35)=" + type, type,
               error_sequence);
        return;
      }

      std::vector<MarketEvent> events;
      try {
        const auto receive_time_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                         std::chrono::system_clock::now().time_since_epoch())
                                         .count();
        const MarketEvent base = base_event(message, frame_index_, record_offset, receive_time_ns);
        if (type == "W") {
          events = project_market_data(message, registry_, base, false);
        } else if (type == "X") {
          events = project_market_data(message, registry_, base, true);
        } else {
          events.push_back(project_admin(message, base, type));
        }
      } catch (const DictionaryError& error) {
        report(FixErrorCode::Dictionary, error.what(), type, error_sequence);
        return;
      } catch (const MappingError& error) {
        report(FixErrorCode::Mapping, error.what(), type, error_sequence);
        return;
      } catch (const FIX::Exception& error) {
        report(FixErrorCode::Mapping, error.what(), type, error_sequence);
        return;
      } catch (const std::exception& error) {
        report(FixErrorCode::Mapping, error.what(), type, error_sequence);
        return;
      }

      ++stats_.messages;
      for (auto& event : events) {
        event.local_sequence = stats_.events++;
      }
      if (event_callback_) {
        emitting = true;
        for (const auto& event : events) {
          event_callback_(event);
        }
        emitting = false;
      }
    } catch (const FIX::InvalidMessage& error) {
      if (emitting) {
        throw;
      }
      report(FixErrorCode::Parse, error.what(), type, error_sequence);
    } catch (const FIX::Exception& error) {
      if (emitting) {
        throw;
      }
      report(FixErrorCode::Parse, error.what(), type, error_sequence);
    }
  }

  const InstrumentRegistry& registry_;
  FIX::DataDictionary dictionary_;
  EventCallback event_callback_;
  ErrorCallback error_callback_;
  FixStats stats_;
  std::string buffer_;
  std::uint64_t base_offset_{0};
  std::uint64_t frame_index_{0};
};

FixDecoder::FixDecoder(const InstrumentRegistry& registry, std::string dictionary_path,
                       EventCallback event_callback, ErrorCallback error_callback)
    : impl_(std::make_unique<Impl>(registry, dictionary_path, std::move(event_callback),
                                   std::move(error_callback))) {}

FixDecoder::~FixDecoder() = default;
FixDecoder::FixDecoder(FixDecoder&&) noexcept = default;
FixDecoder& FixDecoder::operator=(FixDecoder&&) noexcept = default;
std::size_t FixDecoder::feed(const void* data, std::size_t size) { return impl_->feed(data, size); }
bool FixDecoder::finish() { return impl_->finish(); }
void FixDecoder::reset() { impl_->reset(); }
std::size_t FixDecoder::buffered_bytes() const { return impl_->buffered_bytes(); }
const FixStats& FixDecoder::stats() const { return impl_->stats(); }

}  // namespace md
