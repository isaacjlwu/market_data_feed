#include "market/ingest/custom_protocol.h"

#include <algorithm>
#include <array>
#include <limits>

namespace md::custom {
namespace {

constexpr std::size_t kTradePayloadSize = kTradeFrameSize - kHeaderSize - kCrcSize;
constexpr std::size_t kSnapshotPayloadSize = kSnapshotFrameSize - kHeaderSize - kCrcSize;

void put_u16(std::vector<std::uint8_t>& out, std::size_t offset, std::uint16_t value) {
  out[offset] = static_cast<std::uint8_t>(value >> 8);
  out[offset + 1] = static_cast<std::uint8_t>(value);
}

void put_u32(std::vector<std::uint8_t>& out, std::size_t offset, std::uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    out[offset++] = static_cast<std::uint8_t>(value >> shift);
  }
}

void put_u64(std::vector<std::uint8_t>& out, std::size_t offset, std::uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    out[offset++] = static_cast<std::uint8_t>(value >> shift);
  }
}

std::uint16_t get_u16(const std::uint8_t* data) {
  return static_cast<std::uint16_t>((static_cast<std::uint16_t>(data[0]) << 8) |
                                    static_cast<std::uint16_t>(data[1]));
}

std::uint32_t get_u32(const std::uint8_t* data) {
  std::uint32_t value = 0;
  for (int i = 0; i < 4; ++i) {
    value = (value << 8) | data[i];
  }
  return value;
}

std::uint64_t get_u64(const std::uint8_t* data) {
  std::uint64_t value = 0;
  for (int i = 0; i < 8; ++i) {
    value = (value << 8) | data[i];
  }
  return value;
}

std::vector<std::uint8_t> make_frame(MessageType type, std::uint32_t channel_id,
                                     std::uint64_t sequence, std::int64_t exchange_ts_ns,
                                     std::int64_t send_mono_ns, std::size_t payload_size) {
  const std::size_t frame_size = kHeaderSize + payload_size + kCrcSize;
  std::vector<std::uint8_t> out(frame_size, 0);
  put_u32(out, 0, kMagic);
  out[4] = kVersion;
  out[5] = static_cast<std::uint8_t>(type);
  put_u16(out, 6, static_cast<std::uint16_t>(frame_size));
  put_u32(out, 8, channel_id);
  put_u64(out, 12, sequence);
  put_u64(out, 20, static_cast<std::uint64_t>(exchange_ts_ns));
  put_u64(out, 28, static_cast<std::uint64_t>(send_mono_ns));
  return out;
}

void finish_frame(std::vector<std::uint8_t>& out) {
  const std::uint32_t crc = crc32(out.data(), out.size() - kCrcSize);
  put_u32(out, out.size() - kCrcSize, crc);
}

std::size_t expected_frame_size(MessageType type) {
  switch (type) {
    case MessageType::Heartbeat:
      return kHeartbeatFrameSize;
    case MessageType::Trade:
      return kTradeFrameSize;
    case MessageType::Snapshot:
      return kSnapshotFrameSize;
  }
  return 0;
}

bool is_known_type(std::uint8_t type) {
  return type == static_cast<std::uint8_t>(MessageType::Heartbeat) ||
         type == static_cast<std::uint8_t>(MessageType::Trade) ||
         type == static_cast<std::uint8_t>(MessageType::Snapshot);
}

void fill_common(Frame& frame) {
  frame.event.protocol = Protocol::Custom;
  frame.event.channel_id = frame.channel_id;
  frame.event.exchange_time_ns = frame.exchange_ts_ns;
  frame.event.send_mono_ns = frame.send_mono_ns;
  if (frame.sequence <= static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
    frame.event.source_sequence = static_cast<std::int64_t>(frame.sequence);
  }
}

bool decode_payload(Frame& frame, const std::uint8_t* payload) {
  switch (frame.type) {
    case MessageType::Heartbeat:
      frame.event.kind = EventKind::Heartbeat;
      frame.event.continuity = Continuity::HeartbeatOnly;
      return true;
    case MessageType::Trade: {
      if (payload[12] > static_cast<std::uint8_t>(Side::Sell) || payload[13] != 0 ||
          payload[14] != 0 || payload[15] != 0) {
        return false;
      }
      frame.event.kind = EventKind::Trade;
      frame.event.continuity = Continuity::Strict;
      frame.event.instrument_id = get_u32(payload);
      frame.event.price_scale = get_u32(payload + 4);
      frame.event.quantity_scale = get_u32(payload + 8);
      frame.event.side = static_cast<Side>(payload[12]);
      frame.event.trade_price = static_cast<std::int64_t>(get_u64(payload + 16));
      frame.event.trade_quantity = static_cast<std::int64_t>(get_u64(payload + 24));
      frame.event.last_price = frame.event.trade_price;
      frame.event.order_reference = get_u64(payload + 32);
      frame.event.bid_order_reference = get_u64(payload + 40);
      frame.event.ask_order_reference = get_u64(payload + 48);
      return true;
    }
    case MessageType::Snapshot: {
      if (payload[12] != kSnapshotLevels || payload[13] != 0 || payload[14] != 0 ||
          payload[15] != 0) {
        return false;
      }
      frame.event.kind = EventKind::Quote;
      frame.event.continuity = Continuity::Strict;
      frame.event.instrument_id = get_u32(payload);
      frame.event.price_scale = get_u32(payload + 4);
      frame.event.quantity_scale = get_u32(payload + 8);
      frame.event.depth = kSnapshotLevels;
      const std::uint8_t* cursor = payload + 16;
      for (std::size_t level = 0; level < kSnapshotLevels; ++level) {
        frame.event.bid_prices[level] = static_cast<std::int64_t>(get_u64(cursor));
        cursor += 8;
      }
      for (std::size_t level = 0; level < kSnapshotLevels; ++level) {
        frame.event.ask_prices[level] = static_cast<std::int64_t>(get_u64(cursor));
        cursor += 8;
      }
      for (std::size_t level = 0; level < kSnapshotLevels; ++level) {
        frame.event.bid_quantities[level] = static_cast<std::int64_t>(get_u64(cursor));
        cursor += 8;
      }
      for (std::size_t level = 0; level < kSnapshotLevels; ++level) {
        frame.event.ask_quantities[level] = static_cast<std::int64_t>(get_u64(cursor));
        cursor += 8;
      }
      return true;
    }
  }
  return false;
}

std::size_t discard_to_magic(const std::uint8_t* data, std::size_t size, DecodeStats& stats) {
  ++stats.invalid_magic;
  for (std::size_t offset = 1; offset + 4 <= size; ++offset) {
    if (get_u32(data + offset) == kMagic) {
      stats.bytes_discarded += offset;
      return offset;
    }
  }

  std::size_t keep = 0;
  const std::size_t max_keep = std::min<std::size_t>(3, size);
  for (std::size_t length = 1; length <= max_keep; ++length) {
    bool matches = true;
    for (std::size_t i = 0; i < length; ++i) {
      const std::uint8_t magic_byte = static_cast<std::uint8_t>(kMagic >> (24 - 8 * i));
      if (data[size - length + i] != magic_byte) {
        matches = false;
        break;
      }
    }
    if (matches) keep = length;
  }
  const std::size_t discard = size - keep;
  stats.bytes_discarded += discard;
  return discard;
}

constexpr std::array<std::uint32_t, 256> make_crc_table() {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < table.size(); ++i) {
    std::uint32_t crc = i;
    for (int bit = 0; bit < 8; ++bit) {
      crc = (crc >> 1) ^ (0xEDB88320U & (0U - (crc & 1U)));
    }
    table[i] = crc;
  }
  return table;
}
constexpr auto kCrcTable = make_crc_table();

}  // namespace

std::uint32_t crc32(const std::uint8_t* data, std::size_t size) noexcept {
  std::uint32_t crc = 0xFFFFFFFFU;
  for (std::size_t i = 0; i < size; ++i) {
    crc = kCrcTable[(crc ^ data[i]) & 0xFFU] ^ (crc >> 8);
  }
  return crc ^ 0xFFFFFFFFU;
}

std::vector<std::uint8_t> CustomEncoder::encode_heartbeat(std::int64_t exchange_ts_ns,
                                                           std::int64_t send_mono_ns) const {
  auto out = make_frame(MessageType::Heartbeat, channel_id_, next_sequence_, exchange_ts_ns,
                        send_mono_ns, 0);
  finish_frame(out);
  return out;
}

std::vector<std::uint8_t> CustomEncoder::encode_trade(const MarketEvent& event) {
  auto out = make_frame(MessageType::Trade, channel_id_, next_sequence_++, event.exchange_time_ns,
                        event.send_mono_ns, kTradePayloadSize);
  std::uint8_t* payload = out.data() + kHeaderSize;
  payload[12] = static_cast<std::uint8_t>(event.side);
  put_u32(out, kHeaderSize, event.instrument_id);
  put_u32(out, kHeaderSize + 4, event.price_scale);
  put_u32(out, kHeaderSize + 8, event.quantity_scale);
  put_u64(out, kHeaderSize + 16, static_cast<std::uint64_t>(event.trade_price));
  put_u64(out, kHeaderSize + 24, static_cast<std::uint64_t>(event.trade_quantity));
  put_u64(out, kHeaderSize + 32, event.order_reference);
  put_u64(out, kHeaderSize + 40, event.bid_order_reference);
  put_u64(out, kHeaderSize + 48, event.ask_order_reference);
  finish_frame(out);
  return out;
}

std::vector<std::uint8_t> CustomEncoder::encode_snapshot(const MarketEvent& event) {
  auto out = make_frame(MessageType::Snapshot, channel_id_, next_sequence_++, event.exchange_time_ns,
                        event.send_mono_ns, kSnapshotPayloadSize);
  put_u32(out, kHeaderSize, event.instrument_id);
  put_u32(out, kHeaderSize + 4, event.price_scale);
  put_u32(out, kHeaderSize + 8, event.quantity_scale);
  out[kHeaderSize + 12] = kSnapshotLevels;
  std::size_t offset = kHeaderSize + 16;
  for (std::size_t level = 0; level < kSnapshotLevels; ++level) {
    put_u64(out, offset, static_cast<std::uint64_t>(event.bid_prices[level]));
    offset += 8;
  }
  for (std::size_t level = 0; level < kSnapshotLevels; ++level) {
    put_u64(out, offset, static_cast<std::uint64_t>(event.ask_prices[level]));
    offset += 8;
  }
  for (std::size_t level = 0; level < kSnapshotLevels; ++level) {
    put_u64(out, offset, static_cast<std::uint64_t>(event.bid_quantities[level]));
    offset += 8;
  }
  for (std::size_t level = 0; level < kSnapshotLevels; ++level) {
    put_u64(out, offset, static_cast<std::uint64_t>(event.ask_quantities[level]));
    offset += 8;
  }
  finish_frame(out);
  return out;
}

std::size_t CustomDecoder::feed(const std::uint8_t* data, std::size_t size,
                                RawFrameCallback callback, void* context) {
  if (data != nullptr && size != 0) {
    buffer_.insert(buffer_.end(), data, data + size);
  }

  std::size_t emitted = 0;
  std::size_t cursor = 0;
  while (true) {
    const std::size_t available = buffer_.size() - cursor;
    if (available < 4) break;
    const std::uint8_t* current = buffer_.data() + cursor;
    if (get_u32(current) != kMagic) {
      cursor += discard_to_magic(current, available, stats_);
      continue;
    }
    if (available < kHeaderSize) break;

    const std::uint16_t frame_length = get_u16(current + 6);
    if (frame_length < kHeartbeatFrameSize || frame_length > kMaxFrameSize) {
      ++stats_.invalid_length;
      ++cursor;
      ++stats_.bytes_discarded;
      continue;
    }
    if (available < frame_length) break;
    if (current[4] != kVersion) {
      ++stats_.invalid_version;
      cursor += frame_length;
      stats_.bytes_discarded += frame_length;
      continue;
    }
    if (!is_known_type(current[5])) {
      ++stats_.invalid_type;
      cursor += frame_length;
      stats_.bytes_discarded += frame_length;
      continue;
    }

    const MessageType type = static_cast<MessageType>(current[5]);
    if (frame_length != expected_frame_size(type)) {
      ++stats_.invalid_length;
      cursor += frame_length;
      stats_.bytes_discarded += frame_length;
      continue;
    }
    if (crc32(current, frame_length - kCrcSize) !=
        get_u32(current + frame_length - kCrcSize)) {
      ++stats_.invalid_crc;
      cursor += frame_length;
      stats_.bytes_discarded += frame_length;
      continue;
    }

    Frame frame;
    frame.type = type;
    frame.channel_id = get_u32(current + 8);
    frame.sequence = get_u64(current + 12);
    frame.exchange_ts_ns = static_cast<std::int64_t>(get_u64(current + 20));
    frame.send_mono_ns = static_cast<std::int64_t>(get_u64(current + 28));
    fill_common(frame);
    if (!decode_payload(frame, current + kHeaderSize)) {
      ++stats_.invalid_field;
      cursor += frame_length;
      stats_.bytes_discarded += frame_length;
      continue;
    }

    DecodeStatus status = DecodeStatus::Ok;
    if (type != MessageType::Heartbeat) {
      auto it = expected_by_channel_.find(frame.channel_id);
      if (it == expected_by_channel_.end()) {
        it = expected_by_channel_.emplace(frame.channel_id, first_sequence_).first;
      }
      std::uint64_t& expected = it->second;
      if (frame.sequence < expected) {
        status = DecodeStatus::Duplicate;
        ++stats_.duplicate_frames;
      } else {
        if (frame.sequence > expected) {
          status = DecodeStatus::Gap;
          ++stats_.gap_frames;
        }
        expected = frame.sequence + 1;
      }
    }
    ++stats_.decoded_frames;
    switch (type) {
      case MessageType::Heartbeat: ++stats_.heartbeat_frames; break;
      case MessageType::Trade: ++stats_.trade_frames; break;
      case MessageType::Snapshot: ++stats_.snapshot_frames; break;
    }
    DecodedFrame decoded{status, std::move(frame)};
    if (wire_bytes_callback_) {
      wire_bytes_callback_(current, frame_length, decoded);
    }
    callback(context, decoded);
    ++emitted;
    cursor += frame_length;
  }
  if (cursor != 0) {
    buffer_.erase(buffer_.begin(), buffer_.begin() + static_cast<std::ptrdiff_t>(cursor));
  }
  return emitted;
}

std::vector<DecodedFrame> CustomDecoder::feed(const std::uint8_t* data, std::size_t size) {
  std::vector<DecodedFrame> frames;
  feed(data, size, [&frames](const DecodedFrame& frame) { frames.push_back(frame); });
  return frames;
}

void CustomDecoder::set_expected_sequence(std::uint32_t channel_id, std::uint64_t expected) {
  expected_by_channel_[channel_id] = expected;
}

std::uint64_t CustomDecoder::expected_sequence(std::uint32_t channel_id) const {
  const auto it = expected_by_channel_.find(channel_id);
  return it == expected_by_channel_.end() ? first_sequence_ : it->second;
}

void CustomDecoder::reset() {
  expected_by_channel_.clear();
  buffer_.clear();
  stats_ = {};
}

}  // namespace md::custom
