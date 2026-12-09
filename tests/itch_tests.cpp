#include "market/ingest/itch.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

namespace {

int failures = 0;
std::uint64_t checks = 0;

#define CHECK(expression)                                                \
  do {                                                                   \
    ++checks;                                                            \
    if (!(expression)) {                                                 \
      ++failures;                                                        \
      std::cerr << __FILE__ << ':' << __LINE__ << ": CHECK failed: "   \
                << #expression << '\n';                                  \
    }                                                                    \
  } while (false)

constexpr std::uint16_t kLocate = 0x0102;
constexpr std::uint16_t kTracking = 0x0304;
constexpr std::uint64_t kTimestamp = 0x010203040506ULL;
constexpr std::uint64_t kOrder = 0x0102030405060708ULL;
constexpr std::uint64_t kNewOrder = 0x1112131415161718ULL;
constexpr std::uint64_t kMatch = 0x2122232425262728ULL;
constexpr std::uint64_t kShares = 0x05060708ULL;
constexpr std::uint64_t kCrossShares = 0x3132333435363738ULL;
constexpr std::uint32_t kPrice = 0x01020304U;
constexpr std::uint32_t kExecuted = 0x11223344U;
constexpr std::uint32_t kCanceled = 0x55667788U;
constexpr std::uint64_t kPaired = 0x4142434445464748ULL;
constexpr std::uint64_t kImbalance = 0x5152535455565758ULL;

const std::array<char, 23>& known_types() {
  static constexpr std::array<char, 23> types = {
      'S', 'R', 'H', 'Y', 'L', 'V', 'W', 'K', 'J', 'h', 'A', 'F',
      'E', 'C', 'X', 'D', 'U', 'P', 'Q', 'B', 'I', 'N', 'O'};
  return types;
}

std::size_t expected_length(char type) {
  switch (type) {
    case 'S':
    case 'W':
      return 12;
    case 'R':
      return 39;
    case 'H':
      return 25;
    case 'Y':
    case 'N':
      return 20;
    case 'L':
      return 26;
    case 'V':
    case 'J':
    case 'U':
      return 35;
    case 'K':
      return 28;
    case 'h':
      return 21;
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

void put16(std::vector<std::uint8_t>& data, std::size_t offset,
           std::uint16_t value) {
  data[offset] = static_cast<std::uint8_t>(value >> 8);
  data[offset + 1] = static_cast<std::uint8_t>(value);
}

void put32(std::vector<std::uint8_t>& data, std::size_t offset,
           std::uint32_t value) {
  for (int i = 0; i < 4; ++i) {
    data[offset + i] = static_cast<std::uint8_t>(value >> (24 - 8 * i));
  }
}

void put48(std::vector<std::uint8_t>& data, std::size_t offset,
           std::uint64_t value) {
  for (int i = 0; i < 6; ++i) {
    data[offset + i] = static_cast<std::uint8_t>(value >> (40 - 8 * i));
  }
}

void put64(std::vector<std::uint8_t>& data, std::size_t offset,
           std::uint64_t value) {
  for (int i = 0; i < 8; ++i) {
    data[offset + i] = static_cast<std::uint8_t>(value >> (56 - 8 * i));
  }
}

void put_text(std::vector<std::uint8_t>& data, std::size_t offset,
              std::string_view text) {
  std::copy(text.begin(), text.end(), data.begin() + offset);
}

std::vector<std::uint8_t> make_payload(char type) {
  const std::size_t length = expected_length(type);
  std::vector<std::uint8_t> data(length, 0);
  data[0] = static_cast<std::uint8_t>(type);
  put16(data, 1, kLocate);
  put16(data, 3, kTracking);
  put48(data, 5, kTimestamp);

  switch (type) {
    case 'S':
      data[11] = 'Q';
      break;
    case 'R':
      put_text(data, 11, "TEST    ");
      data[19] = 'Q';
      data[20] = 'N';
      put32(data, 21, 100);
      data[25] = 'N';
      data[26] = 'C';
      put_text(data, 27, "XY");
      data[29] = 'P';
      data[30] = 'Y';
      data[31] = 'N';
      data[32] = '1';
      data[33] = 'Y';
      put32(data, 34, 2000);
      data[38] = 'N';
      break;
    case 'H':
      put_text(data, 11, "TEST    ");
      data[19] = 'H';
      data[20] = ' ';
      put_text(data, 21, "RSN ");
      break;
    case 'Y':
      put_text(data, 11, "TEST    ");
      data[19] = '1';
      break;
    case 'L':
      put_text(data, 11, "MPID");
      put_text(data, 15, "TEST    ");
      data[23] = 'Y';
      data[24] = 'N';
      data[25] = 'A';
      break;
    case 'V':
      put64(data, 11, 0x0102030405060708ULL);
      put64(data, 19, 0x1112131415161718ULL);
      put64(data, 27, 0x2122232425262728ULL);
      break;
    case 'W':
      data[11] = '2';
      break;
    case 'K':
      put_text(data, 11, "TEST    ");
      put32(data, 19, 0x01020304U);
      data[23] = 'A';
      put32(data, 24, 0x11121314U);
      break;
    case 'J':
      put_text(data, 11, "TEST    ");
      put32(data, 19, 1000000);
      put32(data, 23, 1100000);
      put32(data, 27, 900000);
      put32(data, 31, 7);
      break;
    case 'h':
      put_text(data, 11, "TEST    ");
      data[19] = 'Q';
      data[20] = 'H';
      break;
    case 'A':
    case 'F':
      put64(data, 11, kOrder);
      data[19] = type == 'A' ? 'B' : 'S';
      put32(data, 20, static_cast<std::uint32_t>(kShares));
      put_text(data, 24, "TEST    ");
      put32(data, 32, kPrice);
      if (type == 'F') {
        put_text(data, 36, "ABCD");
      }
      break;
    case 'E':
    case 'C':
      put64(data, 11, kOrder);
      put32(data, 19, kExecuted);
      put64(data, 23, kMatch);
      if (type == 'C') {
        data[31] = 'Y';
        put32(data, 32, 0x10203040U);
      }
      break;
    case 'X':
      put64(data, 11, kOrder);
      put32(data, 19, kCanceled);
      break;
    case 'D':
      put64(data, 11, kOrder);
      break;
    case 'U':
      put64(data, 11, kOrder);
      put64(data, 19, kNewOrder);
      put32(data, 27, static_cast<std::uint32_t>(kShares));
      put32(data, 31, kPrice);
      break;
    case 'P':
      put64(data, 11, kOrder);
      data[19] = 'S';
      put32(data, 20, static_cast<std::uint32_t>(kShares));
      put_text(data, 24, "TEST    ");
      put32(data, 32, kPrice);
      put64(data, 36, kMatch);
      break;
    case 'Q':
      put64(data, 11, kCrossShares);
      put_text(data, 19, "TEST    ");
      put32(data, 27, 0x01020304U);
      put64(data, 31, kMatch);
      data[39] = 'O';
      break;
    case 'B':
      put64(data, 11, kMatch);
      break;
    case 'I':
      put64(data, 11, kPaired);
      put64(data, 19, kImbalance);
      data[27] = 'S';
      put_text(data, 28, "TEST    ");
      put32(data, 36, 100);
      put32(data, 40, 200);
      put32(data, 44, 300);
      data[48] = 'C';
      data[49] = '3';
      break;
    case 'N':
      put_text(data, 11, "TEST    ");
      data[19] = 'B';
      break;
    case 'O':
      put_text(data, 11, "TEST    ");
      data[19] = 'Y';
      put32(data, 20, 0x10203040U);
      put32(data, 24, 0x11223344U);
      put32(data, 28, 0x12233445U);
      put64(data, 32, 0x0102030405060708ULL);
      put32(data, 40, 0x13243546U);
      put32(data, 44, 0x14253647U);
      break;
    default:
      break;
  }
  return data;
}

std::vector<std::uint8_t> frame(const std::vector<std::uint8_t>& payload) {
  std::vector<std::uint8_t> result(payload.size() + 2);
  put16(result, 0, static_cast<std::uint16_t>(payload.size()));
  std::copy(payload.begin(), payload.end(), result.begin() + 2);
  return result;
}

void append(std::vector<std::uint8_t>& output,
            const std::vector<std::uint8_t>& input) {
  output.insert(output.end(), input.begin(), input.end());
}

void check_text(const std::array<char, 8>& actual, std::string_view expected) {
  CHECK(std::string_view(actual.data(), actual.size()) == expected);
}

void check_text(const std::array<char, 4>& actual, std::string_view expected) {
  CHECK(std::string_view(actual.data(), actual.size()) == expected);
}

void check_text(const std::array<char, 2>& actual, std::string_view expected) {
  CHECK(std::string_view(actual.data(), actual.size()) == expected);
}

void check_golden(const md::ItchMessage& message) {
  CHECK(message.known);
  CHECK(message.message_length == expected_length(message.type));
  CHECK(message.stock_locate == kLocate);
  CHECK(message.tracking_number == kTracking);
  CHECK(message.timestamp == kTimestamp);

  switch (message.type) {
    case 'S':
      CHECK(message.event_code == 'Q');
      break;
    case 'R':
      check_text(message.stock, "TEST    ");
      CHECK(message.market_category == 'Q');
      CHECK(message.financial_status_indicator == 'N');
      CHECK(message.round_lot_size == 100);
      CHECK(message.round_lots_only == 'N');
      CHECK(message.issue_classification == 'C');
      check_text(message.issue_sub_type, "XY");
      CHECK(message.authenticity == 'P');
      CHECK(message.short_sale_threshold_indicator == 'Y');
      CHECK(message.ipo_flag == 'N');
      CHECK(message.luld_reference_price_tier == '1');
      CHECK(message.etp_flag == 'Y');
      CHECK(message.etp_leverage_factor == 2000);
      CHECK(message.inverse_indicator == 'N');
      break;
    case 'H':
      check_text(message.stock, "TEST    ");
      CHECK(message.trading_state == 'H');
      CHECK(message.reserved == ' ');
      check_text(message.reason, "RSN ");
      break;
    case 'Y':
      check_text(message.stock, "TEST    ");
      CHECK(message.reg_sho_action == '1');
      break;
    case 'L':
      check_text(message.mpid, "MPID");
      check_text(message.stock, "TEST    ");
      CHECK(message.primary_market_maker == 'Y');
      CHECK(message.market_maker_mode == 'N');
      CHECK(message.market_participant_state == 'A');
      break;
    case 'V':
      CHECK(message.level1 == 0x0102030405060708ULL);
      CHECK(message.level2 == 0x1112131415161718ULL);
      CHECK(message.level3 == 0x2122232425262728ULL);
      break;
    case 'W':
      CHECK(message.breached_level == '2');
      break;
    case 'K':
      check_text(message.stock, "TEST    ");
      CHECK(message.ipo_release_time == 0x01020304U);
      CHECK(message.ipo_release_qualifier == 'A');
      CHECK(message.ipo_price == 0x11121314U);
      break;
    case 'J':
      check_text(message.stock, "TEST    ");
      CHECK(message.auction_collar_reference_price == 1000000);
      CHECK(message.upper_auction_collar_price == 1100000);
      CHECK(message.lower_auction_collar_price == 900000);
      CHECK(message.auction_collar_extension == 7);
      break;
    case 'h':
      check_text(message.stock, "TEST    ");
      CHECK(message.market_code == 'Q');
      CHECK(message.operational_halt_action == 'H');
      break;
    case 'A':
    case 'F':
      CHECK(message.order_reference == kOrder);
      CHECK(message.buy_sell_indicator == (message.type == 'A' ? 'B' : 'S'));
      CHECK(message.shares == kShares);
      check_text(message.stock, "TEST    ");
      CHECK(message.price == kPrice);
      if (message.type == 'F') {
        check_text(message.attribution, "ABCD");
      }
      break;
    case 'E':
    case 'C':
      CHECK(message.order_reference == kOrder);
      CHECK(message.executed_shares == kExecuted);
      CHECK(message.match_number == kMatch);
      if (message.type == 'C') {
        CHECK(message.printable == 'Y');
        CHECK(message.execution_price == 0x10203040U);
      }
      break;
    case 'X':
      CHECK(message.order_reference == kOrder);
      CHECK(message.canceled_shares == kCanceled);
      break;
    case 'D':
      CHECK(message.order_reference == kOrder);
      break;
    case 'U':
      CHECK(message.order_reference == kOrder);
      CHECK(message.new_order_reference == kNewOrder);
      CHECK(message.shares == kShares);
      CHECK(message.price == kPrice);
      break;
    case 'P':
      CHECK(message.order_reference == kOrder);
      CHECK(message.buy_sell_indicator == 'S');
      CHECK(message.shares == kShares);
      check_text(message.stock, "TEST    ");
      CHECK(message.price == kPrice);
      CHECK(message.match_number == kMatch);
      break;
    case 'Q':
      CHECK(message.shares == kCrossShares);
      check_text(message.stock, "TEST    ");
      CHECK(message.cross_price == 0x01020304U);
      CHECK(message.match_number == kMatch);
      CHECK(message.cross_type == 'O');
      break;
    case 'B':
      CHECK(message.match_number == kMatch);
      break;
    case 'I':
      CHECK(message.paired_shares == kPaired);
      CHECK(message.imbalance_shares == kImbalance);
      CHECK(message.imbalance_direction == 'S');
      check_text(message.stock, "TEST    ");
      CHECK(message.far_price == 100);
      CHECK(message.near_price == 200);
      CHECK(message.current_reference_price == 300);
      CHECK(message.cross_type == 'C');
      CHECK(message.price_variation_indicator == '3');
      break;
    case 'N':
      check_text(message.stock, "TEST    ");
      CHECK(message.interest_flag == 'B');
      break;
    case 'O':
      check_text(message.stock, "TEST    ");
      CHECK(message.open_eligibility_status == 'Y');
      CHECK(message.minimum_allowable_price == 0x10203040U);
      CHECK(message.maximum_allowable_price == 0x11223344U);
      CHECK(message.near_execution_price == 0x12233445U);
      CHECK(message.near_execution_time == 0x0102030405060708ULL);
      CHECK(message.lower_price_range_collar == 0x13243546U);
      CHECK(message.upper_price_range_collar == 0x14253647U);
      break;
    default:
      CHECK(false);
      break;
  }
}

md::EventKind expected_kind(char type) {
  if (type == 'S') {
    return md::EventKind::Session;
  }
  if (type == 'P' || type == 'Q' || type == 'B') {
    return md::EventKind::Trade;
  }
  if (type == 'A' || type == 'F' || type == 'E' || type == 'C' ||
      type == 'X' || type == 'D' || type == 'U') {
    return md::EventKind::Order;
  }
  if (type == 'I') {
    return md::EventKind::Quote;
  }
  return md::EventKind::InstrumentState;
}

void check_projection(const md::ItchMessage& message,
                      const md::MarketEvent& event) {
  CHECK(event.protocol == md::Protocol::Itch);
  CHECK(event.kind == expected_kind(message.type));
  CHECK(event.continuity == md::Continuity::Strict);
  CHECK(event.instrument_id == kLocate);
  CHECK(event.local_sequence == message.record_index);
  CHECK(event.exchange_time_ns == static_cast<std::int64_t>(kTimestamp));
  CHECK(event.record_offset == message.record_offset);
  CHECK(event.record_index == message.record_index);
  CHECK(event.stock_locate == kLocate);
  CHECK(event.tracking_number == kTracking);
  CHECK(event.order_reference == message.order_reference);
  CHECK(event.new_order_reference == message.new_order_reference);

  switch (message.type) {
    case 'A':
    case 'F':
      CHECK(event.order_action == md::OrderAction::Add);
      CHECK(event.side == (message.type == 'A' ? md::Side::Buy : md::Side::Sell));
      CHECK(event.order_price == kPrice);
      CHECK(event.order_quantity == static_cast<std::int64_t>(kShares));
      break;
    case 'E':
      CHECK(event.order_action == md::OrderAction::Execute);
      CHECK(event.order_quantity == kExecuted);
      CHECK(event.trade_quantity == kExecuted);
      break;
    case 'C':
      CHECK(event.order_action == md::OrderAction::Execute);
      CHECK(event.order_price == 0x10203040U);
      CHECK(event.trade_price == 0x10203040U);
      CHECK(event.state_code == 'Y');
      break;
    case 'X':
      CHECK(event.order_action == md::OrderAction::Cancel);
      CHECK(event.order_quantity == kCanceled);
      break;
    case 'D':
      CHECK(event.order_action == md::OrderAction::Delete);
      break;
    case 'U':
      CHECK(event.order_action == md::OrderAction::Replace);
      CHECK(event.order_price == kPrice);
      CHECK(event.order_quantity == static_cast<std::int64_t>(kShares));
      break;
    case 'P':
      CHECK(event.side == md::Side::Sell);
      CHECK(event.trade_price == kPrice);
      CHECK(event.trade_quantity == static_cast<std::int64_t>(kShares));
      break;
    case 'Q':
      CHECK(event.trade_price == 0x01020304U);
      CHECK(event.trade_quantity == static_cast<std::int64_t>(kCrossShares));
      CHECK(event.state_code == 'O');
      break;
    case 'I':
      CHECK(event.side == md::Side::Sell);
      CHECK(event.last_price == 300);
      CHECK(event.total_volume == static_cast<std::int64_t>(kPaired));
      CHECK(event.state_code == 'C');
      break;
    case 'J':
      CHECK(event.last_price == 1000000);
      CHECK(event.upper_limit_price == 1100000);
      CHECK(event.lower_limit_price == 900000);
      break;
    case 'O':
      CHECK(event.state_code == 'Y');
      CHECK(event.last_price == 0x12233445U);
      CHECK(event.lower_limit_price == 0x10203040U);
      CHECK(event.upper_limit_price == 0x11223344U);
      break;
    case 'H':
      CHECK(std::string_view(event.flags_code, 4) == "RSN ");
      break;
    default:
      break;
  }
}

void test_lengths_golden_and_offsets() {
  std::vector<std::uint8_t> stream;
  std::vector<std::uint64_t> offsets;
  for (char type : known_types()) {
    CHECK(md::ItchParser::expected_message_size(type) == expected_length(type));
    offsets.push_back(stream.size());
    append(stream, frame(make_payload(type)));
  }

  std::vector<md::ItchMessage> messages;
  std::vector<md::MarketEvent> events;
  std::vector<md::ItchError> errors;
  md::ItchParser parser(
      [&](const md::ItchMessage& message) { messages.push_back(message); },
      [&](const md::MarketEvent& event) { events.push_back(event); },
      [&](const md::ItchError& error) { errors.push_back(error); });
  CHECK(parser.feed(stream.data(), stream.size()) == stream.size());
  CHECK(parser.finish());
  CHECK(errors.empty());
  CHECK(messages.size() == known_types().size());
  CHECK(events.size() == known_types().size());
  CHECK(parser.stats().records == known_types().size());
  CHECK(parser.stats().messages == known_types().size());
  CHECK(parser.stats().unknown_messages == 0);
  CHECK(parser.stats().length_errors == 0);
  CHECK(parser.stats().bytes_consumed == stream.size());
  if (messages.size() != known_types().size() ||
      events.size() != known_types().size()) {
    return;
  }
  for (std::size_t i = 0; i < known_types().size(); ++i) {
    CHECK(messages[i].type == known_types()[i]);
    CHECK(messages[i].record_offset == offsets[i]);
    CHECK(messages[i].record_index == i);
    CHECK(parser.stats().count(known_types()[i]) == 1);
    check_golden(messages[i]);
    check_projection(messages[i], events[i]);
  }
}

void test_every_split_point() {
  for (char type : known_types()) {
    const std::vector<std::uint8_t> bytes = frame(make_payload(type));
    for (std::size_t split = 0; split <= bytes.size(); ++split) {
      std::vector<md::ItchMessage> messages;
      md::ItchParser parser(
          [&](const md::ItchMessage& message) { messages.push_back(message); });
      CHECK(parser.feed(bytes.data(), split) == split);
      CHECK(parser.feed(bytes.data() + split, bytes.size() - split) ==
            bytes.size() - split);
      CHECK(parser.finish());
      CHECK(messages.size() == 1);
      if (messages.size() == 1) {
        CHECK(messages[0].record_offset == 0);
        CHECK(messages[0].record_index == 0);
        check_golden(messages[0]);
      }
    }
  }
}

void test_bytewise_unknown_and_coalesced() {
  std::vector<std::uint8_t> stream = frame(make_payload('S'));
  const std::uint64_t unknown_z_offset = stream.size();
  append(stream, frame(std::vector<std::uint8_t>{'Z', 1, 2, 3, 4, 5, 6}));
  const std::uint64_t unknown_short_offset = stream.size();
  append(stream, frame(std::vector<std::uint8_t>{'?'}));
  const std::uint64_t add_offset = stream.size();
  append(stream, frame(make_payload('A')));

  std::vector<md::ItchMessage> messages;
  std::vector<md::MarketEvent> events;
  md::ItchParser parser(
      [&](const md::ItchMessage& message) { messages.push_back(message); },
      [&](const md::MarketEvent& event) { events.push_back(event); });
  for (std::uint8_t byte : stream) {
    CHECK(parser.feed(&byte, 1) == 1);
  }
  CHECK(parser.finish());
  CHECK(messages.size() == 4);
  CHECK(events.size() == 2);
  CHECK(parser.stats().records == 4);
  CHECK(parser.stats().messages == 2);
  CHECK(parser.stats().unknown_messages == 2);
  CHECK(parser.stats().count('Z') == 1);
  CHECK(parser.stats().count('?') == 1);
  if (messages.size() == 4) {
    CHECK(messages[1].type == 'Z');
    CHECK(!messages[1].known);
    CHECK(messages[1].message_length == 7);
    CHECK(messages[1].record_offset == unknown_z_offset);
    CHECK(messages[1].record_index == 1);
    CHECK(messages[2].type == '?');
    CHECK(!messages[2].known);
    CHECK(messages[2].record_offset == unknown_short_offset);
    CHECK(messages[2].record_index == 2);
    CHECK(messages[3].type == 'A');
    CHECK(messages[3].record_offset == add_offset);
    CHECK(messages[3].record_index == 3);
    check_golden(messages[3]);
  }
}

void test_invalid_lengths_and_resynchronization() {
  for (char type : known_types()) {
    const std::size_t good_length = expected_length(type);
    const std::array<std::size_t, 2> bad_lengths = {good_length - 1,
                                                    good_length + 1};
    for (std::size_t bad_length : bad_lengths) {
      std::vector<std::uint8_t> bad(bad_length, 0);
      bad[0] = static_cast<std::uint8_t>(type);
      std::vector<std::uint8_t> stream = frame(bad);
      const std::uint64_t good_offset = stream.size();
      append(stream, frame(make_payload('S')));

      std::vector<md::ItchMessage> messages;
      std::vector<md::MarketEvent> events;
      std::vector<md::ItchError> errors;
      md::ItchParser parser(
          [&](const md::ItchMessage& message) { messages.push_back(message); },
          [&](const md::MarketEvent& event) { events.push_back(event); },
          [&](const md::ItchError& error) { errors.push_back(error); });
      const std::size_t split = std::min<std::size_t>(3, stream.size());
      CHECK(parser.feed(stream.data(), split) == split);
      CHECK(parser.feed(stream.data() + split, stream.size() - split) ==
            stream.size() - split);
      CHECK(parser.finish());
      CHECK(parser.stats().records == 2);
      CHECK(parser.stats().messages == 1);
      CHECK(parser.stats().length_errors == 1);
      CHECK(parser.stats().count(type) == (type == 'S' ? 2 : 1));
      CHECK(parser.stats().length_errors_for(type) == 1);
      CHECK(messages.size() == 1);
      CHECK(events.size() == 1);
      CHECK(errors.size() == 1);
      if (errors.size() == 1) {
        CHECK(errors[0].code == md::ItchErrorCode::InvalidLength);
        CHECK(errors[0].type == type);
        CHECK(errors[0].expected_length == good_length);
        CHECK(errors[0].declared_length == bad_length);
        CHECK(errors[0].record_offset == 0);
        CHECK(errors[0].record_index == 0);
      }
      if (messages.size() == 1) {
        CHECK(messages[0].type == 'S');
        CHECK(messages[0].record_offset == good_offset);
        CHECK(messages[0].record_index == 1);
      }
    }
  }

  std::vector<std::uint8_t> stream = {0, 0};
  append(stream, frame(make_payload('S')));
  std::vector<md::ItchError> errors;
  std::vector<md::ItchMessage> messages;
  md::ItchParser parser(
      [&](const md::ItchMessage& message) { messages.push_back(message); }, {},
      [&](const md::ItchError& error) { errors.push_back(error); });
  CHECK(parser.feed(stream.data(), stream.size()) == stream.size());
  CHECK(parser.finish());
  CHECK(parser.stats().records == 2);
  CHECK(parser.stats().messages == 1);
  CHECK(parser.stats().length_errors == 1);
  CHECK(parser.stats().length_errors_for(0) == 1);
  CHECK(parser.stats().count(0) == 0);
  CHECK(messages.size() == 1);
  CHECK(errors.size() == 1);
  if (errors.size() == 1) {
    CHECK(errors[0].type == 0);
    CHECK(errors[0].declared_length == 0);
    CHECK(errors[0].expected_length == 0);
    CHECK(errors[0].record_offset == 0);
    CHECK(errors[0].record_index == 0);
  }
  if (messages.size() == 1) {
    CHECK(messages[0].record_offset == 2);
    CHECK(messages[0].record_index == 1);
  }
}

void test_truncation_finish_and_reset() {
  md::ItchError last_error;
  std::size_t error_count = 0;
  md::ItchParser parser({}, {}, [&](const md::ItchError& error) {
    last_error = error;
    ++error_count;
  });
  const std::uint8_t prefix = 0;
  CHECK(parser.feed(&prefix, 1) == 1);
  CHECK(parser.buffered_bytes() == 1);
  CHECK(!parser.finish());
  CHECK(parser.buffered_bytes() == 0);
  CHECK(parser.stats().truncated_frames == 1);
  CHECK(parser.stats().trailing_bytes == 1);
  CHECK(error_count == 1);
  CHECK(last_error.code == md::ItchErrorCode::TruncatedFrame);
  CHECK(last_error.declared_length == 0);
  CHECK(last_error.available_bytes == 1);
  CHECK(parser.finish());
  CHECK(error_count == 1);

  parser.reset();
  CHECK(parser.stats().records == 0);
  CHECK(parser.stats().bytes_consumed == 0);
  CHECK(parser.stats().truncated_frames == 0);
  std::vector<std::uint8_t> partial = frame(make_payload('A'));
  partial.resize(12);
  CHECK(parser.feed(partial.data(), partial.size()) == partial.size());
  CHECK(!parser.finish());
  CHECK(parser.stats().records == 0);
  CHECK(parser.stats().trailing_bytes == 12);
  CHECK(error_count == 2);
  CHECK(last_error.type == 'A');
  CHECK(last_error.expected_length == 36);
  CHECK(last_error.declared_length == 36);
  CHECK(last_error.available_bytes == 12);
  CHECK(last_error.record_offset == 0);
  CHECK(last_error.record_index == 0);

  parser.reset();
  const std::vector<std::uint8_t> valid = frame(make_payload('D'));
  CHECK(parser.feed(valid.data(), valid.size()) == valid.size());
  CHECK(parser.finish());
  CHECK(parser.stats().messages == 1);
}

void test_record_limit() {
  std::vector<std::uint8_t> stream = frame(make_payload('S'));
  append(stream, frame(make_payload('A')));
  const std::size_t expected_consumed = stream.size();
  append(stream, frame(make_payload('P')));
  std::vector<md::ItchMessage> messages;
  md::ItchParser parser(
      [&](const md::ItchMessage& message) { messages.push_back(message); });
  parser.set_record_limit(2);
  CHECK(parser.feed(stream.data(), stream.size()) == expected_consumed);
  CHECK(parser.limit_reached());
  CHECK(parser.stats().records == 2);
  CHECK(parser.stats().bytes_consumed == expected_consumed);
  CHECK(messages.size() == 2);
  CHECK(parser.finish());
  CHECK(parser.feed(stream.data() + expected_consumed,
                    stream.size() - expected_consumed) == 0);
}

std::filesystem::path temporary_path() {
  const auto stamp = std::chrono::high_resolution_clock::now()
                         .time_since_epoch()
                         .count();
  return std::filesystem::temp_directory_path() /
         ("md_itch_scan_" + std::to_string(stamp) + ".bin");
}

void write_file(const std::filesystem::path& path,
                const std::vector<std::uint8_t>& bytes) {
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  output.write(reinterpret_cast<const char*>(bytes.data()),
               static_cast<std::streamsize>(bytes.size()));
  output.close();
  CHECK(output.good());
}

void test_streaming_file_scan() {
  const std::filesystem::path path = temporary_path();
  std::vector<std::uint8_t> bytes = frame(make_payload('S'));
  append(bytes, frame(make_payload('A')));
  const std::uint64_t limited_size = bytes.size();
  append(bytes, frame(std::vector<std::uint8_t>{'Z', 1, 2, 3}));
  append(bytes, frame(make_payload('B')));
  write_file(path, bytes);

  std::vector<md::ItchMessage> messages;
  std::vector<md::MarketEvent> events;
  md::ItchScanSummary limited = md::scan_itch_file(
      path.string(), 2,
      [&](const md::ItchMessage& message) { messages.push_back(message); },
      [&](const md::MarketEvent& event) { events.push_back(event); });
  CHECK(limited.ok);
  CHECK(!limited.complete);
  CHECK(limited.limit_reached);
  CHECK(limited.bytes_read == bytes.size());
  CHECK(limited.stats.bytes_consumed == limited_size);
  CHECK(limited.stats.records == 2);
  CHECK(limited.stats.messages == 2);
  CHECK(limited.events == 2);
  CHECK(messages.size() == 2);
  CHECK(events.size() == 2);

  const md::ItchScanSummary full = md::scan_itch_file(path.string());
  CHECK(full.ok);
  CHECK(full.complete);
  CHECK(!full.limit_reached);
  CHECK(full.stats.records == 4);
  CHECK(full.stats.messages == 3);
  CHECK(full.stats.unknown_messages == 1);
  CHECK(full.stats.length_errors == 0);
  CHECK(full.events == 3);
  CHECK(full.stats.count('Z') == 1);

  write_file(path, std::vector<std::uint8_t>{0});
  const md::ItchScanSummary truncated = md::scan_itch_file(path.string());
  CHECK(!truncated.ok);
  CHECK(!truncated.complete);
  CHECK(truncated.error == "truncated_frame");
  CHECK(truncated.stats.truncated_frames == 1);
  CHECK(truncated.stats.trailing_bytes == 1);

  const md::ItchScanSummary missing =
      md::scan_itch_file(path.string() + ".missing");
  CHECK(!missing.ok);
  CHECK(missing.error == "open_failed");
  std::filesystem::remove(path);
}

}  // namespace

int main() {
  test_lengths_golden_and_offsets();
  test_every_split_point();
  test_bytewise_unknown_and_coalesced();
  test_invalid_lengths_and_resynchronization();
  test_truncation_finish_and_reset();
  test_record_limit();
  test_streaming_file_scan();

  if (failures == 0) {
    std::cout << "itch_tests: PASS; " << known_types().size()
              << " message types, " << checks << " checks\n";
    return 0;
  }
  std::cerr << "itch_tests: FAIL; " << failures << " failures out of " << checks
            << " checks\n";
  return 1;
}
