#include "market/ingest/public_protocols.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <iostream>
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

using Bytes = std::vector<std::uint8_t>;

constexpr std::uint32_t kPacketSequence = 0x01020304U;
constexpr std::uint32_t kPacketSendSeconds = 1700000100U;
constexpr std::uint32_t kPacketSendNanoseconds = 123456789U;
constexpr std::uint64_t kPacketSendingTimeNs =
    static_cast<std::uint64_t>(kPacketSendSeconds) * 1000000000ULL +
    kPacketSendNanoseconds;
constexpr std::uint32_t kSymbolIndex = 0x11223344U;
constexpr std::uint32_t kSymbolSequence = 0x22334455U;
constexpr std::uint32_t kOrderId = 0x33445566U;
constexpr std::uint32_t kOrderPrice = 12345678U;
constexpr std::uint32_t kOrderQuantity = 789U;
constexpr std::uint32_t kTradeSourceSeconds = 1700000200U;
constexpr std::uint32_t kTradeSourceNanoseconds = 999999999U;
constexpr std::int64_t kTradeExchangeTimeNs =
    static_cast<std::int64_t>(kTradeSourceSeconds) * 1000000000LL +
    kTradeSourceNanoseconds;
constexpr std::uint32_t kTradeSymbolIndex = 0x44556677U;
constexpr std::uint32_t kTradeSymbolSequence = 0x55667788U;
constexpr std::uint32_t kTradeId = 0x66778899U;
constexpr std::uint32_t kTradePrice = 87654321U;
constexpr std::uint32_t kTradeQuantity = 321U;
constexpr std::uint32_t kCmeSequence = 0x10203040U;
constexpr std::uint64_t kCmeSendingTime = 0x0102030405060708ULL;

const md::PublicProtocolOptions kOptions{777777, 42, 9, 10000};

void put16(Bytes& data, std::size_t offset, std::uint16_t value) {
  data[offset] = static_cast<std::uint8_t>(value);
  data[offset + 1] = static_cast<std::uint8_t>(value >> 8);
}

void put32(Bytes& data, std::size_t offset, std::uint32_t value) {
  data[offset] = static_cast<std::uint8_t>(value);
  data[offset + 1] = static_cast<std::uint8_t>(value >> 8);
  data[offset + 2] = static_cast<std::uint8_t>(value >> 16);
  data[offset + 3] = static_cast<std::uint8_t>(value >> 24);
}

void put64(Bytes& data, std::size_t offset, std::uint64_t value) {
  for (std::size_t i = 0; i < 8; ++i) {
    data[offset + i] = static_cast<std::uint8_t>(value >> (i * 8));
  }
}

void append(Bytes& output, const Bytes& input) {
  output.insert(output.end(), input.begin(), input.end());
}

std::uint16_t arca_message_size(std::uint16_t type) {
  switch (type) {
    case 100:
    case 101:
      return 31;
    case 102:
      return 23;
    case 103:
      return 34;
    case 220:
      return 54;
    default:
      return 0;
  }
}

std::uint32_t arca_source_offset(std::uint16_t type) {
  return 1000U + static_cast<std::uint32_t>(type);
}

Bytes make_arca_message(std::uint16_t type) {
  Bytes data(arca_message_size(type), 0);
  put16(data, 0, arca_message_size(type));
  put16(data, 2, type);

  if (type == 220) {
    put32(data, 4, kTradeSourceSeconds);
    put32(data, 8, kTradeSourceNanoseconds);
    put32(data, 12, kTradeSymbolIndex);
    put32(data, 16, kTradeSymbolSequence);
    put32(data, 20, kTradeId);
    put32(data, 24, kTradePrice);
    put32(data, 28, kTradeQuantity);
    data[32] = 'T';
    data[33] = '1';
    data[34] = '2';
    data[35] = '3';
    data[36] = 'X';
    data[37] = 'L';
    put32(data, 38, 900001U);
    put32(data, 42, 91U);
    put32(data, 46, 899999U);
    put32(data, 50, 92U);
    return data;
  }

  put32(data, 4, arca_source_offset(type));
  put32(data, 8, kSymbolIndex);
  put32(data, 12, kSymbolSequence);
  put32(data, 16, kOrderId);
  switch (type) {
    case 100:
    case 101:
      put32(data, 20, kOrderPrice);
      put32(data, 24, kOrderQuantity);
      data[28] = type == 100 ? 'B' : 'S';
      data[29] = 'G';
      data[30] = type == 100 ? 'O' : 'R';
      break;
    case 102:
      data[20] = 'B';
      data[21] = 'G';
      data[22] = 'D';
      break;
    case 103:
      put32(data, 20, kOrderPrice);
      put32(data, 24, kOrderQuantity);
      data[28] = 'G';
      data[29] = 'E';
      put32(data, 30, kTradeId);
      break;
    default:
      break;
  }
  return data;
}

Bytes make_arca_packet(const std::vector<Bytes>& messages,
                       std::uint8_t delivery_flag,
                       std::uint8_t declared_count) {
  Bytes data(16, 0);
  data[2] = delivery_flag;
  data[3] = declared_count;
  put32(data, 4, kPacketSequence);
  put32(data, 8, kPacketSendSeconds);
  put32(data, 12, kPacketSendNanoseconds);
  for (const Bytes& message : messages) {
    append(data, message);
  }
  put16(data, 0, static_cast<std::uint16_t>(data.size()));
  return data;
}

Bytes make_cme_message(std::uint16_t template_id, std::uint16_t block_length,
                       std::uint16_t body_size = 0) {
  const std::uint16_t message_size =
      static_cast<std::uint16_t>(8U + body_size);
  Bytes data(static_cast<std::size_t>(message_size) + 2U, 0);
  put16(data, 0, message_size);
  put16(data, 2, block_length);
  put16(data, 4, template_id);
  put16(data, 6, 1);
  put16(data, 8, 9);
  for (std::size_t i = 10; i < data.size(); ++i) {
    data[i] = static_cast<std::uint8_t>(i);
  }
  return data;
}

Bytes make_cme_packet(const std::vector<Bytes>& messages) {
  Bytes data(12, 0);
  put32(data, 0, kCmeSequence);
  put64(data, 4, kCmeSendingTime);
  for (const Bytes& message : messages) {
    append(data, message);
  }
  return data;
}

void check_options(const md::MarketEvent& event) {
  CHECK(event.receive_time_ns == kOptions.receive_time_ns);
  CHECK(event.source_id == kOptions.source_id);
  CHECK(event.channel_id == kOptions.channel_id);
  CHECK(event.price_scale == kOptions.price_scale);
}

void check_arca_envelope(const md::PublicPacketResult& result,
                         const md::PublicMessageResult& message,
                         std::uint16_t type, std::size_t offset) {
  CHECK(message.status == md::PublicMessageStatus::Ok);
  CHECK(message.offset == offset);
  CHECK(message.message_type == type);
  CHECK(message.message_size == arca_message_size(type));
  CHECK(message.packet_sequence == kPacketSequence);
  CHECK(message.message_sequence == static_cast<std::int64_t>(kPacketSequence));
  CHECK(message.has_event);
  check_options(message.event);
  CHECK(message.event.protocol == md::Protocol::NyseArca);
  CHECK(message.event.continuity == md::Continuity::Session);
  CHECK(message.event.source_sequence == md::kUnavailableSequence);
  CHECK(message.event.local_sequence == 0);
  CHECK(message.event.record_offset == 0);
  CHECK(message.event.record_index == 0);
  CHECK(message.event.exchange_time_ns ==
        (type == 220 ? message.source_time_ns : md::kUnavailableSequence));
  CHECK(result.sending_time_ns == kPacketSendingTimeNs);
}

void test_arca_golden_messages() {
  constexpr std::array<std::uint16_t, 5> types = {100, 101, 102, 103, 220};
  std::vector<Bytes> wire_messages;
  for (std::uint16_t type : types) {
    wire_messages.push_back(make_arca_message(type));
  }
  const Bytes wire = make_arca_packet(wire_messages, 0, 5);
  const md::PublicPacketResult result =
      md::decode_arca_xdp_packet(wire.data(), wire.size(), kOptions);

  CHECK(result.protocol == md::Protocol::NyseArca);
  CHECK(result.status == md::PublicPacketStatus::Ok);
  CHECK(static_cast<std::size_t>(result.declared_packet_size) == wire.size());
  CHECK(result.declared_message_count == 5);
  CHECK(result.packet_sequence == kPacketSequence);
  CHECK(result.send_time_seconds == kPacketSendSeconds);
  CHECK(result.send_time_nanoseconds == kPacketSendNanoseconds);
  CHECK(result.sending_time_ns == kPacketSendingTimeNs);
  CHECK(result.messages.size() == types.size());
  if (result.messages.size() != types.size()) {
    return;
  }

  // Same-packet events stay independently processable without a duplicate
  // strict source sequence; reordering can use PublicMessageResult metadata.
  CHECK(result.messages[0].event.source_sequence == md::kUnavailableSequence);
  CHECK(result.messages[1].event.source_sequence == md::kUnavailableSequence);
  CHECK(result.messages[0].event.continuity == md::Continuity::Session);
  CHECK(result.messages[1].event.continuity == md::Continuity::Session);

  std::size_t offset = 16;
  for (std::size_t i = 0; i < types.size(); ++i) {
    const std::uint16_t type = types[i];
    const md::PublicMessageResult& message = result.messages[i];
    const md::MarketEvent& event = message.event;
    check_arca_envelope(result, message, type, offset);
    CHECK(message.index == i);
    CHECK(event.kind ==
          (type == 220 ? md::EventKind::Trade : md::EventKind::Order));

    if (type == 220) {
      CHECK(message.source_time_ns == kTradeExchangeTimeNs);
      CHECK(message.symbol_sequence == kTradeSymbolSequence);
      CHECK(event.instrument_id == kTradeSymbolIndex);
      CHECK(event.tracking_number == kTradeId);
      CHECK(event.last_price == kTradePrice);
      CHECK(event.trade_price == kTradePrice);
      CHECK(event.trade_quantity == kTradeQuantity);
      CHECK(event.side == md::Side::Unknown);
      CHECK(std::string_view(event.flags_code, 4) == "T123");
      CHECK(event.state_code == 'X');
      CHECK(event.entry_type == 'L');
      CHECK(event.depth == 1);
      CHECK(event.ask_prices[0] == 900001U);
      CHECK(event.ask_quantities[0] == 91U);
      CHECK(event.bid_prices[0] == 899999U);
      CHECK(event.bid_quantities[0] == 92U);
    } else {
      CHECK(message.source_time_ns == arca_source_offset(type));
      CHECK(message.source_time_ns !=
            static_cast<std::int64_t>(kPacketSendingTimeNs));
      CHECK(message.symbol_sequence == kSymbolSequence);
      CHECK(event.instrument_id == kSymbolIndex);
      CHECK(event.order_reference == kOrderId);
      CHECK(event.exchange_time_ns == md::kUnavailableSequence);
      if (type != 103) {
        CHECK(event.side == (type == 101 ? md::Side::Sell : md::Side::Buy));
      }
      CHECK(event.entry_type == 'G');
      if (type == 100 || type == 101) {
        CHECK(event.order_action ==
              (type == 100 ? md::OrderAction::Add : md::OrderAction::Replace));
        CHECK(event.order_price == kOrderPrice);
        CHECK(event.order_quantity == kOrderQuantity);
        CHECK(event.state_code == (type == 100 ? 'O' : 'R'));
      } else if (type == 102) {
        CHECK(event.order_action == md::OrderAction::Delete);
        CHECK(event.state_code == 'D');
      } else if (type == 103) {
        CHECK(event.order_action == md::OrderAction::Execute);
        CHECK(event.side == md::Side::Unknown);
        CHECK(event.order_price == kOrderPrice);
        CHECK(event.order_quantity == kOrderQuantity);
        CHECK(event.trade_price == kOrderPrice);
        CHECK(event.trade_quantity == kOrderQuantity);
        CHECK(event.tracking_number == kTradeId);
        CHECK(event.state_code == 'E');
      }
    }
    offset += static_cast<std::size_t>(arca_message_size(type));
  }

  const Bytes& add = wire_messages[0];
  CHECK(add.size() == 31);
  CHECK(add[0] == 31);
  CHECK(add[1] == 0);
  CHECK(add[2] == 100);
  CHECK(add[3] == 0);
  CHECK(wire[4] == 0x04);
  CHECK(wire[5] == 0x03);
  CHECK(wire[6] == 0x02);
  CHECK(wire[7] == 0x01);
}

void test_arca_heartbeat_and_unknown_resynchronization() {
  const Bytes heartbeat = make_arca_packet({}, 1, 0);
  const md::PublicPacketResult heartbeat_result =
      md::decode_arca_xdp_packet(heartbeat.data(), heartbeat.size(), kOptions);
  CHECK(heartbeat_result.status == md::PublicPacketStatus::Ok);
  CHECK(heartbeat_result.declared_message_count == 0);
  CHECK(heartbeat_result.messages.size() == 1);
  if (heartbeat_result.messages.size() == 1) {
    const md::PublicMessageResult& message = heartbeat_result.messages[0];
    CHECK(message.status == md::PublicMessageStatus::Heartbeat);
    CHECK(message.offset == 16);
    CHECK(message.message_size == 0);
    CHECK(message.has_event);
    CHECK(message.event.protocol == md::Protocol::NyseArca);
    CHECK(message.event.kind == md::EventKind::Heartbeat);
    CHECK(message.event.continuity == md::Continuity::HeartbeatOnly);
    CHECK(message.event.source_sequence == md::kUnavailableSequence);
    CHECK(message.event.exchange_time_ns ==
          static_cast<std::int64_t>(kPacketSendingTimeNs));
    CHECK(message.event.local_sequence == 0);
    CHECK(message.event.record_offset == 0);
    CHECK(message.event.record_index == 0);
    check_options(message.event);
  }

  Bytes unknown(8, 0);
  put16(unknown, 0, 8);
  put16(unknown, 2, 999);
  unknown[4] = 0xaa;
  unknown[5] = 0xbb;
  const Bytes wire = make_arca_packet({unknown, make_arca_message(100)}, 0, 2);
  const md::PublicPacketResult result =
      md::decode_arca_xdp_packet(wire.data(), wire.size(), kOptions);
  CHECK(result.status == md::PublicPacketStatus::Ok);
  CHECK(result.messages.size() == 2);
  if (result.messages.size() == 2) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::Unsupported);
    CHECK(result.messages[0].message_type == 999);
    CHECK(result.messages[0].message_size == 8);
    CHECK(!result.messages[0].has_event);
    check_arca_envelope(result, result.messages[1], 100, 24);
    CHECK(result.messages[1].index == 1);
  }
}

void test_arca_packet_and_message_length_failures() {
  md::PublicPacketResult result = md::decode_arca_xdp_packet(nullptr, 0, kOptions);
  CHECK(result.protocol == md::Protocol::NyseArca);
  CHECK(result.status == md::PublicPacketStatus::Truncated);

  const Bytes short_header(15, 0);
  result = md::decode_arca_xdp_packet(short_header.data(), short_header.size());
  CHECK(result.status == md::PublicPacketStatus::Truncated);

  Bytes invalid = make_arca_packet({}, 0, 0);
  put16(invalid, 0, 15);
  result = md::decode_arca_xdp_packet(invalid.data(), invalid.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);
  put16(invalid, 0, 1401);
  result = md::decode_arca_xdp_packet(invalid.data(), invalid.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);

  Bytes truncated = make_arca_packet({make_arca_message(100)}, 0, 1);
  truncated.pop_back();
  result = md::decode_arca_xdp_packet(truncated.data(), truncated.size());
  CHECK(result.status == md::PublicPacketStatus::Truncated);
  CHECK(result.messages.empty());

  Bytes extra = make_arca_packet({}, 0, 0);
  extra.push_back(0);
  result = md::decode_arca_xdp_packet(extra.data(), extra.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);

  Bytes inner_truncated = make_arca_packet({make_arca_message(100)}, 0, 1);
  inner_truncated.pop_back();
  put16(inner_truncated, 0,
        static_cast<std::uint16_t>(inner_truncated.size()));
  result = md::decode_arca_xdp_packet(inner_truncated.data(), inner_truncated.size());
  CHECK(result.status == md::PublicPacketStatus::Truncated);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::Truncated);
    CHECK(result.messages[0].message_size == 31);
    CHECK(result.messages[0].available_bytes == 30);
    CHECK(!result.messages[0].has_event);
  }

  Bytes bad_add = make_arca_message(100);
  bad_add.resize(30);
  put16(bad_add, 0, 30);
  const Bytes bad_length_wire =
      make_arca_packet({bad_add, make_arca_message(102)}, 0, 2);
  result = md::decode_arca_xdp_packet(bad_length_wire.data(), bad_length_wire.size(),
                                      kOptions);
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);
  CHECK(result.messages.size() == 2);
  if (result.messages.size() == 2) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::InvalidLength);
    CHECK(result.messages[0].expected_size == 31);
    CHECK(result.messages[0].message_size == 30);
    CHECK(!result.messages[0].has_event);
    check_arca_envelope(result, result.messages[1], 102, 46);
  }

  Bytes zero_size = make_arca_packet({}, 0, 1);
  append(zero_size, Bytes{0, 0});
  put16(zero_size, 0, static_cast<std::uint16_t>(zero_size.size()));
  result = md::decode_arca_xdp_packet(zero_size.data(), zero_size.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::InvalidLength);
    CHECK(result.messages[0].message_size == 0);
    CHECK(result.messages[0].expected_size == 4);
  }

  Bytes one_byte = make_arca_packet({}, 0, 1);
  one_byte.push_back(0);
  put16(one_byte, 0, static_cast<std::uint16_t>(one_byte.size()));
  result = md::decode_arca_xdp_packet(one_byte.data(), one_byte.size());
  CHECK(result.status == md::PublicPacketStatus::Truncated);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::Truncated);
    CHECK(result.messages[0].expected_size == 2);
  }
}

void test_arca_count_and_side_failures() {
  const Bytes missing_wire = make_arca_packet({make_arca_message(100)}, 0, 2);
  md::PublicPacketResult result =
      md::decode_arca_xdp_packet(missing_wire.data(), missing_wire.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidCount);
  CHECK(result.messages.size() == 2);
  if (result.messages.size() == 2) {
    CHECK(result.messages[0].has_event);
    CHECK(result.messages[1].status == md::PublicMessageStatus::InvalidCount);
    CHECK(result.messages[1].index == 1);
    CHECK(result.messages[1].offset == missing_wire.size());
  }

  const Bytes extra_wire =
      make_arca_packet({make_arca_message(100), make_arca_message(102)}, 0, 1);
  result = md::decode_arca_xdp_packet(extra_wire.data(), extra_wire.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidCount);
  CHECK(result.messages.size() == 2);
  if (result.messages.size() == 2) {
    CHECK(result.messages[0].has_event);
    CHECK(result.messages[1].status == md::PublicMessageStatus::InvalidCount);
    CHECK(result.messages[1].offset == 47);
    CHECK(result.messages[1].available_bytes == 23);
    CHECK(!result.messages[1].has_event);
  }

  Bytes bad_side = make_arca_message(100);
  bad_side[28] = 'X';
  const Bytes side_wire =
      make_arca_packet({bad_side, make_arca_message(102)}, 0, 2);
  result = md::decode_arca_xdp_packet(side_wire.data(), side_wire.size(), kOptions);
  CHECK(result.status == md::PublicPacketStatus::Ok);
  CHECK(result.messages.size() == 2);
  if (result.messages.size() == 2) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::InvalidSide);
    CHECK(!result.messages[0].has_event);
    CHECK(result.messages[0].symbol_sequence == kSymbolSequence);
    check_arca_envelope(result, result.messages[1], 102, 47);
  }

  const Bytes bad_heartbeat = make_arca_packet({}, 1, 1);
  result = md::decode_arca_xdp_packet(bad_heartbeat.data(), bad_heartbeat.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidCount);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::InvalidCount);
    CHECK(!result.messages[0].has_event);
  }
}

void check_cme_heartbeat(const md::PublicMessageResult& message,
                         std::size_t offset, std::size_t index) {
  CHECK(message.status == md::PublicMessageStatus::Heartbeat);
  CHECK(message.offset == offset);
  CHECK(message.index == index);
  CHECK(message.message_type == 12);
  CHECK(message.message_size == 8);
  CHECK(message.block_length == 0);
  CHECK(message.schema_id == 1);
  CHECK(message.schema_version == 9);
  CHECK(message.packet_sequence == kCmeSequence);
  CHECK(message.message_sequence == static_cast<std::int64_t>(kCmeSequence));
  CHECK(message.source_time_ns == static_cast<std::int64_t>(kCmeSendingTime));
  CHECK(message.has_event);
  CHECK(message.event.protocol == md::Protocol::CmeMdp);
  CHECK(message.event.kind == md::EventKind::Heartbeat);
  CHECK(message.event.continuity == md::Continuity::HeartbeatOnly);
  CHECK(message.event.source_sequence == static_cast<std::int64_t>(kCmeSequence));
  CHECK(message.event.exchange_time_ns == static_cast<std::int64_t>(kCmeSendingTime));
  CHECK(message.event.local_sequence == 0);
  CHECK(message.event.record_offset == 0);
  CHECK(message.event.record_index == 0);
  check_options(message.event);
}

void test_cme_golden_heartbeat_and_unknown() {
  const Bytes unknown = make_cme_message(99, 4, 4);
  const Bytes heartbeat = make_cme_message(12, 0);
  const Bytes wire = make_cme_packet({unknown, heartbeat});
  const md::PublicPacketResult result =
      md::decode_cme_mdp3_packet(wire.data(), wire.size(), kOptions);

  CHECK(result.protocol == md::Protocol::CmeMdp);
  CHECK(result.status == md::PublicPacketStatus::Ok);
  CHECK(result.packet_sequence == kCmeSequence);
  CHECK(result.sending_time_ns == kCmeSendingTime);
  CHECK(result.declared_packet_size == 0);
  CHECK(result.declared_message_count == 0);
  CHECK(result.messages.size() == 2);
  if (result.messages.size() != 2) {
    return;
  }

  const md::PublicMessageResult& first = result.messages[0];
  CHECK(first.status == md::PublicMessageStatus::Unsupported);
  CHECK(first.offset == 12);
  CHECK(first.index == 0);
  CHECK(first.message_type == 99);
  CHECK(first.message_size == 12);
  CHECK(first.block_length == 4);
  CHECK(first.schema_id == 1);
  CHECK(first.schema_version == 9);
  CHECK(first.source_time_ns == static_cast<std::int64_t>(kCmeSendingTime));
  CHECK(!first.has_event);
  check_cme_heartbeat(result.messages[1], 26, 1);

  const Bytes empty = make_cme_packet({});
  const md::PublicPacketResult empty_result =
      md::decode_cme_mdp3_packet(empty.data(), empty.size());
  CHECK(empty_result.status == md::PublicPacketStatus::Ok);
  CHECK(empty_result.packet_sequence == kCmeSequence);
  CHECK(empty_result.messages.empty());
}

void test_cme_failures_and_resynchronization() {
  const Bytes short_header(11, 0);
  md::PublicPacketResult result =
      md::decode_cme_mdp3_packet(short_header.data(), short_header.size());
  CHECK(result.protocol == md::Protocol::CmeMdp);
  CHECK(result.status == md::PublicPacketStatus::Truncated);

  Bytes trailing_prefix = make_cme_packet({});
  trailing_prefix.push_back(0);
  result = md::decode_cme_mdp3_packet(trailing_prefix.data(), trailing_prefix.size());
  CHECK(result.status == md::PublicPacketStatus::Truncated);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::Truncated);
    CHECK(result.messages[0].offset == 12);
    CHECK(result.messages[0].available_bytes == 1);
    CHECK(result.messages[0].expected_size == 2);
  }

  Bytes truncated = make_cme_packet({make_cme_message(12, 0)});
  truncated.pop_back();
  result = md::decode_cme_mdp3_packet(truncated.data(), truncated.size());
  CHECK(result.status == md::PublicPacketStatus::Truncated);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::Truncated);
    CHECK(result.messages[0].message_size == 8);
    CHECK(result.messages[0].available_bytes == 9);
    CHECK(!result.messages[0].has_event);
  }

  Bytes short_message(6, 0);
  put16(short_message, 0, 4);
  const Bytes short_wire =
      make_cme_packet({short_message, make_cme_message(12, 0)});
  result = md::decode_cme_mdp3_packet(short_wire.data(), short_wire.size(), kOptions);
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);
  CHECK(result.messages.size() == 2);
  if (result.messages.size() == 2) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::InvalidLength);
    CHECK(result.messages[0].message_size == 4);
    CHECK(result.messages[0].expected_size == 8);
    CHECK(!result.messages[0].has_event);
    check_cme_heartbeat(result.messages[1], 18, 1);
  }

  const Bytes zero_wire = make_cme_packet({Bytes{0, 0}});
  result = md::decode_cme_mdp3_packet(zero_wire.data(), zero_wire.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::InvalidLength);
    CHECK(result.messages[0].message_size == 0);
    CHECK(result.messages[0].expected_size == 8);
  }

  const Bytes body_wire = make_cme_packet({make_cme_message(12, 0, 1)});
  result = md::decode_cme_mdp3_packet(body_wire.data(), body_wire.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::InvalidLength);
    CHECK(result.messages[0].message_type == 12);
    CHECK(result.messages[0].message_size == 9);
    CHECK(result.messages[0].expected_size == 8);
    CHECK(!result.messages[0].has_event);
  }

  const Bytes block_wire = make_cme_packet({make_cme_message(12, 2)});
  result = md::decode_cme_mdp3_packet(block_wire.data(), block_wire.size());
  CHECK(result.status == md::PublicPacketStatus::InvalidLength);
  CHECK(result.messages.size() == 1);
  if (result.messages.size() == 1) {
    CHECK(result.messages[0].status == md::PublicMessageStatus::InvalidLength);
    CHECK(result.messages[0].block_length == 2);
    CHECK(!result.messages[0].has_event);
  }
}

}  // namespace

int main() {
  test_arca_golden_messages();
  test_arca_heartbeat_and_unknown_resynchronization();
  test_arca_packet_and_message_length_failures();
  test_arca_count_and_side_failures();
  test_cme_golden_heartbeat_and_unknown();
  test_cme_failures_and_resynchronization();

  if (failures == 0) {
    std::cout << "public_protocol_tests: PASS; " << checks << " checks\n";
    return 0;
  }
  std::cerr << "public_protocol_tests: FAIL; " << failures << " failures out of "
            << checks << " checks\n";
  return 1;
}
