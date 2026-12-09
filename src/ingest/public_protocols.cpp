#include "market/ingest/public_protocols.h"

namespace md {
namespace {

constexpr std::size_t kArcaPacketHeaderSize = 16;
constexpr std::size_t kArcaMessageHeaderSize = 4;
constexpr std::size_t kArcaMaximumPacketSize = 1400;
constexpr std::size_t kCmePacketHeaderSize = 12;
constexpr std::size_t kCmeFramingSize = 2;
constexpr std::size_t kCmeSbeHeaderSize = 8;
constexpr std::uint16_t kCmeHeartbeatTemplate = 12;
constexpr std::uint64_t kNanosecondsPerSecond = 1000000000ULL;

std::uint16_t read_u16_le(const std::uint8_t* data) {
  return static_cast<std::uint16_t>(
      static_cast<std::uint16_t>(data[0]) |
      static_cast<std::uint16_t>(static_cast<std::uint16_t>(data[1]) << 8));
}

std::uint32_t read_u32_le(const std::uint8_t* data) {
  return static_cast<std::uint32_t>(data[0]) |
         (static_cast<std::uint32_t>(data[1]) << 8) |
         (static_cast<std::uint32_t>(data[2]) << 16) |
         (static_cast<std::uint32_t>(data[3]) << 24);
}

std::uint64_t read_u64_le(const std::uint8_t* data) {
  return static_cast<std::uint64_t>(read_u32_le(data)) |
         (static_cast<std::uint64_t>(read_u32_le(data + 4)) << 32);
}

std::uint64_t combine_time(std::uint32_t seconds, std::uint32_t nanoseconds) {
  return static_cast<std::uint64_t>(seconds) * kNanosecondsPerSecond +
         static_cast<std::uint64_t>(nanoseconds);
}

Side parse_arca_side(std::uint8_t value) {
  if (value == static_cast<std::uint8_t>('B')) {
    return Side::Buy;
  }
  if (value == static_cast<std::uint8_t>('S')) {
    return Side::Sell;
  }
  return Side::Unknown;
}

std::uint16_t expected_arca_message_size(std::uint16_t type) {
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

PublicMessageResult base_message(std::uint32_t packet_sequence,
                                 std::size_t offset, std::size_t index,
                                 std::size_t available_bytes) {
  PublicMessageResult message;
  message.offset = offset;
  message.index = index;
  message.available_bytes = available_bytes;
  message.packet_sequence = packet_sequence;
  message.message_sequence = static_cast<std::int64_t>(packet_sequence);
  return message;
}

void note_structural_error(PublicPacketResult& packet,
                           PublicMessageStatus status) {
  if (packet.status != PublicPacketStatus::Ok) {
    return;
  }
  switch (status) {
    case PublicMessageStatus::Truncated:
      packet.status = PublicPacketStatus::Truncated;
      break;
    case PublicMessageStatus::InvalidLength:
      packet.status = PublicPacketStatus::InvalidLength;
      break;
    case PublicMessageStatus::InvalidCount:
      packet.status = PublicPacketStatus::InvalidCount;
      break;
    default:
      break;
  }
}

MarketEvent base_event(const PublicProtocolOptions& options, Protocol protocol,
                       EventKind kind, Continuity continuity) {
  MarketEvent event;
  event.protocol = protocol;
  event.kind = kind;
  event.continuity = continuity;
  event.source_id = options.source_id;
  event.channel_id = options.channel_id;
  event.price_scale = options.price_scale;
  event.receive_time_ns = options.receive_time_ns;
  return event;
}

void project_arca_message(const std::uint8_t* data,
                          const PublicProtocolOptions& options,
                          PublicMessageResult& message) {
  const std::uint16_t type = message.message_type;
  Side side = Side::Unknown;

  if (type == 220) {
    const std::uint32_t source_seconds = read_u32_le(data + 4);
    const std::uint32_t source_nanoseconds = read_u32_le(data + 8);
    message.source_time_ns =
        static_cast<std::int64_t>(combine_time(source_seconds, source_nanoseconds));
    message.symbol_sequence = static_cast<std::int64_t>(read_u32_le(data + 16));
  } else {
    // Types 100-103 carry only a nanosecond offset from Time Reference. Keep
    // that offset verbatim instead of combining it with the packet SendTime.
    message.source_time_ns = static_cast<std::int64_t>(read_u32_le(data + 4));
    message.symbol_sequence = static_cast<std::int64_t>(read_u32_le(data + 12));
    if (type == 100 || type == 101) {
      side = parse_arca_side(data[28]);
    } else if (type == 102) {
      side = parse_arca_side(data[20]);
    }
    if ((type == 100 || type == 101 || type == 102) && side == Side::Unknown) {
      message.status = PublicMessageStatus::InvalidSide;
      return;
    }
  }

  // Packet and symbol sequences remain protocol metadata: a packet sequence is
  // shared by same-packet events and is not a strict per-event sequence.
  MarketEvent event = base_event(options, Protocol::NyseArca,
                                 type == 220 ? EventKind::Trade : EventKind::Order,
                                 Continuity::Session);
  // Only Trade220 has an absolute source time; 100-103 retain unavailable
  // exchange_time_ns because their raw SourceTimeNS values are relative.
  if (type == 220) {
    event.exchange_time_ns = message.source_time_ns;
  }
  event.side = side;

  if (type == 220) {
    event.instrument_id = read_u32_le(data + 12);
    event.tracking_number = read_u32_le(data + 20);
    const std::int64_t trade_price =
        static_cast<std::int64_t>(read_u32_le(data + 24));
    const std::int64_t trade_quantity =
        static_cast<std::int64_t>(read_u32_le(data + 28));
    event.last_price = trade_price;
    event.trade_price = trade_price;
    event.trade_quantity = trade_quantity;
    for (std::size_t i = 0; i < 4; ++i) {
      event.flags_code[i] = static_cast<char>(data[32 + i]);
    }
    event.state_code = static_cast<char>(data[36]);
    event.entry_type = static_cast<char>(data[37]);
    event.depth = 1;
    event.ask_prices[0] = static_cast<std::int64_t>(read_u32_le(data + 38));
    event.ask_quantities[0] = static_cast<std::int64_t>(read_u32_le(data + 42));
    event.bid_prices[0] = static_cast<std::int64_t>(read_u32_le(data + 46));
    event.bid_quantities[0] = static_cast<std::int64_t>(read_u32_le(data + 50));
  } else {
    event.instrument_id = read_u32_le(data + 8);
    event.order_reference = read_u32_le(data + 16);
    switch (type) {
      case 100:
      case 101:
        event.order_action = type == 100 ? OrderAction::Add : OrderAction::Replace;
        event.order_price = static_cast<std::int64_t>(read_u32_le(data + 20));
        event.order_quantity = static_cast<std::int64_t>(read_u32_le(data + 24));
        event.entry_type = static_cast<char>(data[29]);
        event.state_code = static_cast<char>(data[30]);
        break;
      case 102:
        event.order_action = OrderAction::Delete;
        event.entry_type = static_cast<char>(data[21]);
        event.state_code = static_cast<char>(data[22]);
        break;
      case 103: {
        event.order_action = OrderAction::Execute;
        const std::int64_t execution_price =
            static_cast<std::int64_t>(read_u32_le(data + 20));
        const std::int64_t execution_quantity =
            static_cast<std::int64_t>(read_u32_le(data + 24));
        event.order_price = execution_price;
        event.order_quantity = execution_quantity;
        event.trade_price = execution_price;
        event.trade_quantity = execution_quantity;
        event.entry_type = static_cast<char>(data[28]);
        event.state_code = static_cast<char>(data[29]);
        event.tracking_number = read_u32_le(data + 30);
        break;
      }
      default:
        break;
    }
  }

  message.event = event;
  message.has_event = true;
}

PublicMessageResult make_arca_heartbeat(
    const PublicPacketResult& packet, const PublicProtocolOptions& options) {
  PublicMessageResult message =
      base_message(packet.packet_sequence, kArcaPacketHeaderSize, 0, 0);
  message.status = PublicMessageStatus::Heartbeat;
  message.source_time_ns = static_cast<std::int64_t>(packet.sending_time_ns);
  message.event = base_event(options, Protocol::NyseArca, EventKind::Heartbeat,
                             Continuity::HeartbeatOnly);
  message.event.exchange_time_ns = message.source_time_ns;
  message.has_event = true;
  return message;
}

MarketEvent make_cme_heartbeat(const PublicMessageResult& message,
                               const PublicProtocolOptions& options) {
  MarketEvent event = base_event(options, Protocol::CmeMdp, EventKind::Heartbeat,
                                 Continuity::HeartbeatOnly);
  event.source_sequence = static_cast<std::int64_t>(message.packet_sequence);
  event.exchange_time_ns = message.source_time_ns;
  return event;
}

}  // namespace

PublicPacketResult decode_arca_xdp_packet(const void* data, std::size_t size,
                                          const PublicProtocolOptions& options) {
  PublicPacketResult result;
  result.protocol = Protocol::NyseArca;
  if (data == nullptr || size < kArcaPacketHeaderSize) {
    result.status = PublicPacketStatus::Truncated;
    return result;
  }

  const auto* bytes = static_cast<const std::uint8_t*>(data);
  result.declared_packet_size = read_u16_le(bytes);
  result.declared_message_count = bytes[3];
  result.packet_sequence = read_u32_le(bytes + 4);
  result.send_time_seconds = read_u32_le(bytes + 8);
  result.send_time_nanoseconds = read_u32_le(bytes + 12);
  result.sending_time_ns =
      combine_time(result.send_time_seconds, result.send_time_nanoseconds);

  const std::size_t packet_size = result.declared_packet_size;
  if (packet_size < kArcaPacketHeaderSize ||
      packet_size > kArcaMaximumPacketSize) {
    result.status = PublicPacketStatus::InvalidLength;
    return result;
  }
  if (size < packet_size) {
    result.status = PublicPacketStatus::Truncated;
    return result;
  }
  if (size != packet_size) {
    result.status = PublicPacketStatus::InvalidLength;
    return result;
  }

  const bool heartbeat = bytes[2] == 1;
  if (heartbeat) {
    if (packet_size != kArcaPacketHeaderSize) {
      PublicMessageResult message =
          base_message(result.packet_sequence, kArcaPacketHeaderSize, 0,
                       packet_size - kArcaPacketHeaderSize);
      message.status = PublicMessageStatus::InvalidLength;
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      return result;
    }
    if (result.declared_message_count != 0) {
      PublicMessageResult message =
          base_message(result.packet_sequence, kArcaPacketHeaderSize, 0, 0);
      message.status = PublicMessageStatus::InvalidCount;
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      return result;
    }
    result.messages.push_back(make_arca_heartbeat(result, options));
    return result;
  }

  std::size_t offset = kArcaPacketHeaderSize;
  if (result.declared_message_count == 0) {
    if (packet_size != kArcaPacketHeaderSize) {
      PublicMessageResult message = base_message(result.packet_sequence, offset, 0,
                                                 packet_size - offset);
      message.status = PublicMessageStatus::InvalidCount;
      result.messages.push_back(message);
      note_structural_error(result, message.status);
    }
    return result;
  }

  const std::size_t message_count = result.declared_message_count;
  for (std::size_t index = 0; index < message_count; ++index) {
    if (offset == packet_size) {
      PublicMessageResult message =
          base_message(result.packet_sequence, offset, index, 0);
      message.status = PublicMessageStatus::InvalidCount;
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      return result;
    }

    const std::size_t remaining = packet_size - offset;
    PublicMessageResult message =
        base_message(result.packet_sequence, offset, index, remaining);
    if (remaining < 2) {
      message.status = PublicMessageStatus::Truncated;
      message.expected_size = 2;
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      return result;
    }

    const std::size_t message_size = read_u16_le(bytes + offset);
    message.message_size = static_cast<std::uint16_t>(message_size);
    if (message_size > remaining) {
      message.status = PublicMessageStatus::Truncated;
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      return result;
    }
    if (message_size < kArcaMessageHeaderSize) {
      message.status = PublicMessageStatus::InvalidLength;
      message.expected_size = static_cast<std::uint16_t>(kArcaMessageHeaderSize);
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      if (message_size == 0) {
        return result;
      }
      offset += message_size;
      continue;
    }

    const std::uint8_t* message_data = bytes + offset;
    message.message_type = read_u16_le(message_data + 2);
    const std::size_t expected_size =
        expected_arca_message_size(message.message_type);
    if (expected_size == 0) {
      message.status = PublicMessageStatus::Unsupported;
    } else if (message_size != expected_size) {
      message.status = PublicMessageStatus::InvalidLength;
      message.expected_size = static_cast<std::uint16_t>(expected_size);
    } else {
      project_arca_message(message_data, options, message);
    }

    note_structural_error(result, message.status);
    result.messages.push_back(message);
    offset += message_size;
  }

  if (offset != packet_size) {
    PublicMessageResult message =
        base_message(result.packet_sequence, offset, message_count,
                     packet_size - offset);
    message.status = PublicMessageStatus::InvalidCount;
    result.messages.push_back(message);
    note_structural_error(result, message.status);
  }
  return result;
}

PublicPacketResult decode_cme_mdp3_packet(const void* data, std::size_t size,
                                          const PublicProtocolOptions& options) {
  PublicPacketResult result;
  result.protocol = Protocol::CmeMdp;
  if (data == nullptr || size < kCmePacketHeaderSize) {
    result.status = PublicPacketStatus::Truncated;
    return result;
  }

  const auto* bytes = static_cast<const std::uint8_t*>(data);
  result.packet_sequence = read_u32_le(bytes);
  result.sending_time_ns = read_u64_le(bytes + 4);

  std::size_t offset = kCmePacketHeaderSize;
  std::size_t index = 0;
  while (offset < size) {
    const std::size_t remaining = size - offset;
    PublicMessageResult message =
        base_message(result.packet_sequence, offset, index, remaining);
    message.source_time_ns = static_cast<std::int64_t>(result.sending_time_ns);
    if (remaining < kCmeFramingSize) {
      message.status = PublicMessageStatus::Truncated;
      message.expected_size = static_cast<std::uint16_t>(kCmeFramingSize);
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      return result;
    }

    const std::size_t message_size = read_u16_le(bytes + offset);
    message.message_size = static_cast<std::uint16_t>(message_size);
    if (message_size > remaining - kCmeFramingSize) {
      message.status = PublicMessageStatus::Truncated;
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      return result;
    }
    if (message_size < kCmeSbeHeaderSize) {
      message.status = PublicMessageStatus::InvalidLength;
      message.expected_size = static_cast<std::uint16_t>(kCmeSbeHeaderSize);
      result.messages.push_back(message);
      note_structural_error(result, message.status);
      if (message_size == 0) {
        return result;
      }
      offset += kCmeFramingSize + message_size;
      ++index;
      continue;
    }

    const std::uint8_t* sbe = bytes + offset + kCmeFramingSize;
    message.block_length = read_u16_le(sbe);
    message.message_type = read_u16_le(sbe + 2);
    message.schema_id = read_u16_le(sbe + 4);
    message.schema_version = read_u16_le(sbe + 6);

    if (message.message_type != kCmeHeartbeatTemplate) {
      message.status = PublicMessageStatus::Unsupported;
    } else if (message_size != kCmeSbeHeaderSize || message.block_length != 0) {
      // Bounded decoder assumption: Heartbeat12 has blockLength zero and an
      // empty body. Reject schema variants rather than inventing body fields.
      message.status = PublicMessageStatus::InvalidLength;
      message.expected_size = static_cast<std::uint16_t>(kCmeSbeHeaderSize);
    } else {
      message.status = PublicMessageStatus::Heartbeat;
      message.event = make_cme_heartbeat(message, options);
      message.has_event = true;
    }

    note_structural_error(result, message.status);
    result.messages.push_back(message);
    offset += kCmeFramingSize + message_size;
    ++index;
  }
  return result;
}

}  // namespace md
