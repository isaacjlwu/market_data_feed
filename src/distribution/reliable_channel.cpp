#include "market/distribution/reliable_channel.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <utility>
#include <vector>
#include <zlib.h>

namespace md::distribution {
namespace {

constexpr std::uint32_t kReliableMagic = 0x4D445243U;  // "MDRC"
constexpr std::size_t kVersionOffset = 4;
constexpr std::size_t kTypeOffset = 6;
constexpr std::size_t kReservedOffset = 7;
constexpr std::size_t kFrameSizeOffset = 8;
constexpr std::size_t kSessionOffset = 12;
constexpr std::size_t kStreamOffset = 20;
constexpr std::size_t kSequenceOffset = 24;
constexpr std::size_t kFirstSequenceOffset = 32;
constexpr std::size_t kLastSequenceOffset = 40;
constexpr std::size_t kPayloadSizeOffset = 48;
constexpr std::size_t kCrcOffset = 52;
static_assert(kCrcOffset + sizeof(std::uint32_t) == kReliableWireHeaderSize);
static_assert(kReliableWireFrameSize <= std::numeric_limits<std::uint32_t>::max());
static_assert(sizeof(MarketEvent) <= std::numeric_limits<uInt>::max());

void put_u16(std::uint8_t* output, std::size_t offset, std::uint16_t value) noexcept {
  output[offset] = static_cast<std::uint8_t>(value >> 8U);
  output[offset + 1] = static_cast<std::uint8_t>(value);
}

void put_u32(std::uint8_t* output, std::size_t offset, std::uint32_t value) noexcept {
  for (std::size_t i = 0; i < 4; ++i) {
    output[offset + i] = static_cast<std::uint8_t>(value >> (24U - 8U * i));
  }
}

void put_u64(std::uint8_t* output, std::size_t offset, std::uint64_t value) noexcept {
  for (std::size_t i = 0; i < 8; ++i) {
    output[offset + i] = static_cast<std::uint8_t>(value >> (56U - 8U * i));
  }
}

std::uint16_t get_u16(const std::uint8_t* input, std::size_t offset) noexcept {
  return static_cast<std::uint16_t>((static_cast<std::uint16_t>(input[offset]) << 8U) |
                                    static_cast<std::uint16_t>(input[offset + 1]));
}

std::uint32_t get_u32(const std::uint8_t* input, std::size_t offset) noexcept {
  std::uint32_t value = 0;
  for (std::size_t i = 0; i < 4; ++i) {
    value = (value << 8U) | input[offset + i];
  }
  return value;
}

std::uint64_t get_u64(const std::uint8_t* input, std::size_t offset) noexcept {
  std::uint64_t value = 0;
  for (std::size_t i = 0; i < 8; ++i) {
    value = (value << 8U) | input[offset + i];
  }
  return value;
}

bool valid_type(ReliableMessageType type) noexcept {
  switch (type) {
    case ReliableMessageType::Event:
    case ReliableMessageType::Ack:
    case ReliableMessageType::Retransmit:
    case ReliableMessageType::SnapshotRequest:
    case ReliableMessageType::Snapshot:
      return true;
  }
  return false;
}

bool valid_wire_length(const std::uint8_t* frame) noexcept {
  return get_u32(frame, kFrameSizeOffset) ==
             static_cast<std::uint32_t>(kReliableWireFrameSize) &&
         get_u32(frame, kPayloadSizeOffset) == static_cast<std::uint32_t>(sizeof(MarketEvent));
}

std::uint32_t reliable_frame_crc(const std::uint8_t* frame) noexcept {
  uLong crc = ::crc32(0L, Z_NULL, 0);
  crc = ::crc32(crc, frame, static_cast<uInt>(kCrcOffset));
  crc = ::crc32(crc, frame + kReliableWireHeaderSize, static_cast<uInt>(sizeof(MarketEvent)));
  return static_cast<std::uint32_t>(crc);
}

constexpr std::size_t kNotFound = std::numeric_limits<std::size_t>::max();

std::size_t find_magic(const std::vector<std::uint8_t>& buffer, std::size_t start) noexcept {
  if (start >= buffer.size()) {
    return kNotFound;
  }
  for (std::size_t offset = start; offset + 4U <= buffer.size(); ++offset) {
    if (get_u32(buffer.data() + offset, 0) == kReliableMagic) {
      return offset;
    }
  }
  return kNotFound;
}

std::size_t trailing_magic_prefix(const std::vector<std::uint8_t>& buffer) noexcept {
  const std::size_t longest = std::min<std::size_t>(3, buffer.size());
  for (std::size_t length = longest; length > 0; --length) {
    bool matches_magic = true;
    for (std::size_t i = 0; i < length; ++i) {
      const auto expected = static_cast<std::uint8_t>(kReliableMagic >> (24U - 8U * i));
      if (buffer[buffer.size() - length + i] != expected) {
        matches_magic = false;
        break;
      }
    }
    if (matches_magic) {
      return length;
    }
  }
  return 0;
}

std::size_t resynchronize(const std::vector<std::uint8_t>& buffer,
                          std::size_t current) noexcept {
  const std::size_t next = find_magic(buffer, current + 1U);
  return next == kNotFound ? buffer.size() - trailing_magic_prefix(buffer) : next;
}

bool matches(const ReliableMessage& message, std::uint64_t session_id,
             std::uint32_t stream_id) noexcept {
  return message.session_id == session_id && message.stream_id == stream_id;
}

ReliableMessage control_message(ReliableMessageType type, std::uint64_t session_id,
                                std::uint32_t stream_id) noexcept {
  ReliableMessage message;
  message.type = type;
  message.session_id = session_id;
  message.stream_id = stream_id;
  return message;
}

void append_ack(std::uint64_t session_id, std::uint32_t stream_id, std::uint64_t sequence,
                std::uint64_t first_sequence, std::vector<ReliableMessage>& responses) {
  if (sequence < first_sequence) {
    return;
  }
  ReliableMessage ack = control_message(ReliableMessageType::Ack, session_id, stream_id);
  ack.sequence = sequence;
  responses.push_back(ack);
}

}  // namespace

std::size_t encode_reliable_frame(const ReliableMessage& message, std::uint8_t* output,
                                  std::size_t capacity) noexcept {
  if (output == nullptr || capacity < kReliableWireFrameSize || !valid_type(message.type)) {
    return 0;
  }
  std::fill_n(output, kReliableWireFrameSize, std::uint8_t{0});
  put_u32(output, 0, kReliableMagic);
  put_u16(output, kVersionOffset, kReliableWireVersion);
  output[kTypeOffset] = static_cast<std::uint8_t>(message.type);
  put_u32(output, kFrameSizeOffset, static_cast<std::uint32_t>(kReliableWireFrameSize));
  put_u64(output, kSessionOffset, message.session_id);
  put_u32(output, kStreamOffset, message.stream_id);
  put_u64(output, kSequenceOffset, message.sequence);
  put_u64(output, kFirstSequenceOffset, message.first_sequence);
  put_u64(output, kLastSequenceOffset, message.last_sequence);
  put_u32(output, kPayloadSizeOffset, static_cast<std::uint32_t>(sizeof(MarketEvent)));
  std::memcpy(output + kReliableWireHeaderSize, &message.event, sizeof(MarketEvent));
  put_u32(output, kCrcOffset, reliable_frame_crc(output));
  return kReliableWireFrameSize;
}

std::vector<std::uint8_t> make_reliable_frame(const ReliableMessage& message) {
  std::vector<std::uint8_t> frame(kReliableWireFrameSize);
  if (encode_reliable_frame(message, frame.data(), frame.size()) == 0) {
    throw std::invalid_argument("reliable message type is invalid");
  }
  return frame;
}

ReliableDecodeStatus decode_reliable_frame(const std::uint8_t* frame, std::size_t size,
                                           ReliableMessage& message) noexcept {
  if (frame == nullptr || size < 4U) {
    return ReliableDecodeStatus::Truncated;
  }
  if (get_u32(frame, 0) != kReliableMagic) {
    return ReliableDecodeStatus::InvalidMagic;
  }
  if (size < kReliableWireHeaderSize) {
    return ReliableDecodeStatus::Truncated;
  }
  if (size > kReliableWireFrameSize || !valid_wire_length(frame)) {
    return ReliableDecodeStatus::InvalidLength;
  }
  if (size < kReliableWireFrameSize) {
    return ReliableDecodeStatus::Truncated;
  }
  if (get_u16(frame, kVersionOffset) != kReliableWireVersion) {
    return ReliableDecodeStatus::InvalidVersion;
  }
  const auto type = static_cast<ReliableMessageType>(frame[kTypeOffset]);
  if (!valid_type(type)) {
    return ReliableDecodeStatus::InvalidType;
  }
  if (frame[kReservedOffset] != 0) {
    return ReliableDecodeStatus::InvalidField;
  }
  if (get_u32(frame, kCrcOffset) != reliable_frame_crc(frame)) {
    return ReliableDecodeStatus::InvalidCrc;
  }

  ReliableMessage decoded;
  decoded.type = type;
  decoded.session_id = get_u64(frame, kSessionOffset);
  decoded.stream_id = get_u32(frame, kStreamOffset);
  decoded.sequence = get_u64(frame, kSequenceOffset);
  decoded.first_sequence = get_u64(frame, kFirstSequenceOffset);
  decoded.last_sequence = get_u64(frame, kLastSequenceOffset);
  std::memcpy(&decoded.event, frame + kReliableWireHeaderSize, sizeof(MarketEvent));
  message = decoded;
  return ReliableDecodeStatus::Ok;
}

std::vector<ReliableDecodeResult> ReliableStreamDecoder::feed(const std::uint8_t* data,
                                                              std::size_t size) {
  if (data == nullptr && size != 0) {
    return {{ReliableDecodeStatus::InvalidLength, ReliableMessage{}}};
  }
  if (size != 0) {
    buffer_.insert(buffer_.end(), data, data + size);
  }

  std::vector<ReliableDecodeResult> results;
  std::size_t offset = 0;
  while (buffer_.size() - offset >= 4U) {
    if (get_u32(buffer_.data() + offset, 0) != kReliableMagic) {
      results.push_back({ReliableDecodeStatus::InvalidMagic, ReliableMessage{}});
      offset = resynchronize(buffer_, offset);
      continue;
    }
    if (buffer_.size() - offset < kReliableWireHeaderSize) {
      break;
    }
    if (!valid_wire_length(buffer_.data() + offset)) {
      results.push_back({ReliableDecodeStatus::InvalidLength, ReliableMessage{}});
      offset = resynchronize(buffer_, offset);
      continue;
    }
    if (buffer_.size() - offset < kReliableWireFrameSize) {
      break;
    }

    ReliableDecodeResult result;
    result.status = decode_reliable_frame(buffer_.data() + offset, kReliableWireFrameSize,
                                          result.message);
    results.push_back(std::move(result));
    offset += kReliableWireFrameSize;
  }
  if (offset != 0) {
    buffer_.erase(buffer_.begin(),
                  buffer_.begin() + static_cast<std::vector<std::uint8_t>::difference_type>(offset));
  }
  return results;
}

ReliableDecodeStatus ReliableStreamDecoder::finish() noexcept {
  if (buffer_.empty()) {
    return ReliableDecodeStatus::Ok;
  }
  buffer_.clear();
  return ReliableDecodeStatus::Truncated;
}

void ReliableStreamDecoder::reset() noexcept { buffer_.clear(); }
std::size_t ReliableStreamDecoder::buffered_bytes() const noexcept { return buffer_.size(); }

struct ReliableSender::Impl {
  struct Entry {
    std::uint64_t sequence{0};
    MarketEvent event{};
  };

  explicit Impl(ReliableSenderConfig input) : config(input), history(input.history_capacity) {
    if (config.history_capacity == 0 || config.max_retransmit == 0) {
      throw std::invalid_argument("reliable history and retransmit limit must be positive");
    }
    if (config.first_sequence == 0 ||
        config.first_sequence == std::numeric_limits<std::uint64_t>::max()) {
      throw std::invalid_argument("reliable first sequence is outside the usable range");
    }
  }

  ReliableMessage message(ReliableMessageType type) const noexcept {
    return control_message(type, config.session_id, config.stream_id);
  }

  const Entry& front() const noexcept { return history[head]; }

  void pop_front() noexcept {
    head = (head + 1U) % history.size();
    --count;
  }

  void push_back(std::uint64_t sequence, const MarketEvent& event) noexcept {
    Entry& entry = history[(head + count) % history.size()];
    entry.sequence = sequence;
    entry.event = event;
    ++count;
  }

  const Entry* find(std::uint64_t sequence) const noexcept {
    if (count == 0) {
      return nullptr;
    }
    const std::uint64_t oldest = front().sequence;
    const std::uint64_t latest = next - 1U;
    if (sequence < oldest || sequence > latest) {
      return nullptr;
    }
    const auto offset = static_cast<std::size_t>(sequence - oldest);
    return &history[(head + offset) % history.size()];
  }

  void append_event(std::uint64_t sequence, ReliableMessageType type,
                    std::vector<ReliableMessage>& outbound) const {
    const Entry* entry = find(sequence);
    if (entry == nullptr) {
      return;
    }
    ReliableMessage message_out = message(type);
    message_out.sequence = sequence;
    message_out.event = entry->event;
    outbound.push_back(message_out);
  }

  ReliableStatus recover(std::uint64_t requested,
                         std::vector<ReliableMessage>& outbound) const {
    if (count == 0) {
      return ReliableStatus::Unavailable;
    }
    const std::uint64_t oldest = front().sequence;
    const std::uint64_t latest = next - 1U;
    if (requested > latest + 1U) {
      return ReliableStatus::Invalid;
    }
    if (requested == latest + 1U) {
      return ReliableStatus::Ok;
    }

    const std::uint64_t snapshot_sequence = requested <= oldest ? oldest : requested - 1U;
    append_event(snapshot_sequence, ReliableMessageType::Snapshot, outbound);
    if (outbound.empty()) {
      return ReliableStatus::Unavailable;
    }
    for (std::uint64_t sequence = snapshot_sequence + 1U;
         sequence <= latest && outbound.size() < config.max_retransmit; ++sequence) {
      append_event(sequence, ReliableMessageType::Event, outbound);
    }
    return ReliableStatus::Ok;
  }

  ReliableSenderConfig config;
  std::vector<Entry> history;
  std::size_t head{0};
  std::size_t count{0};
  std::uint64_t next{config.first_sequence};
  std::uint64_t acknowledged{config.first_sequence - 1U};
};

ReliableSender::ReliableSender(ReliableSenderConfig config) : impl_(new Impl(config)) {}
ReliableSender::~ReliableSender() = default;

ReliablePublishResult ReliableSender::publish(const MarketEvent& event,
                                              ReliableMessage& outbound) {
  if (impl_->next == 0 || impl_->next == std::numeric_limits<std::uint64_t>::max()) {
    return {ReliableStatus::Invalid, 0};
  }
  if (impl_->count == impl_->history.size()) {
    if (impl_->front().sequence > impl_->acknowledged) {
      return {ReliableStatus::Backpressure, 0};
    }
    impl_->pop_front();
  }

  const std::uint64_t sequence = impl_->next;
  outbound = impl_->message(ReliableMessageType::Event);
  outbound.sequence = sequence;
  outbound.event = event;
  impl_->push_back(sequence, event);
  ++impl_->next;
  return {ReliableStatus::Ok, sequence};
}

ReliableStatus ReliableSender::consume(const ReliableMessage& input,
                                       std::vector<ReliableMessage>& outbound) {
  outbound.clear();
  if (!matches(input, impl_->config.session_id, impl_->config.stream_id)) {
    return ReliableStatus::SessionMismatch;
  }
  const std::uint64_t latest = impl_->next - 1U;
  if (input.type == ReliableMessageType::Ack) {
    if (input.sequence > latest || input.sequence < impl_->config.first_sequence - 1U) {
      return ReliableStatus::Invalid;
    }
    impl_->acknowledged = std::max(impl_->acknowledged, input.sequence);
    return ReliableStatus::Ok;
  }
  if (input.type == ReliableMessageType::SnapshotRequest) {
    if (input.first_sequence == 0) {
      return ReliableStatus::Invalid;
    }
    return impl_->recover(input.first_sequence, outbound);
  }
  if (input.type != ReliableMessageType::Retransmit || input.first_sequence == 0 ||
      input.last_sequence < input.first_sequence) {
    return ReliableStatus::Invalid;
  }
  if (impl_->count == 0 || input.first_sequence > latest) {
    return ReliableStatus::Unavailable;
  }

  const std::uint64_t oldest = impl_->front().sequence;
  if (input.first_sequence < oldest) {
    return impl_->recover(input.first_sequence, outbound);
  }
  const std::uint64_t end = std::min(input.last_sequence, latest);
  for (std::uint64_t sequence = input.first_sequence;
       sequence <= end && outbound.size() < impl_->config.max_retransmit; ++sequence) {
    impl_->append_event(sequence, ReliableMessageType::Event, outbound);
  }
  return outbound.empty() ? ReliableStatus::Unavailable : ReliableStatus::Ok;
}

std::uint64_t ReliableSender::next_sequence() const noexcept { return impl_->next; }
std::uint64_t ReliableSender::acknowledged_sequence() const noexcept {
  return impl_->acknowledged;
}
std::uint64_t ReliableSender::oldest_sequence() const noexcept {
  return impl_->count == 0 ? 0 : impl_->front().sequence;
}
std::size_t ReliableSender::history_size() const noexcept { return impl_->count; }
std::size_t ReliableSender::history_capacity() const noexcept { return impl_->history.size(); }

struct ReliableReceiver::Impl {
  struct Slot {
    bool occupied{false};
    ReliableDelivery delivery{};
  };

  explicit Impl(ReliableReceiverConfig input) : config(input), slots(input.window_size) {
    if (config.window_size == 0) {
      throw std::invalid_argument("reliable receiver window must be positive");
    }
    if (config.first_sequence == 0 ||
        config.first_sequence == std::numeric_limits<std::uint64_t>::max()) {
      throw std::invalid_argument("reliable first sequence is outside the usable range");
    }
  }

  ReliableMessage message(ReliableMessageType type) const noexcept {
    return control_message(type, config.session_id, config.stream_id);
  }

  bool occupied(std::uint64_t sequence) const noexcept {
    const Slot& slot = slots[sequence % slots.size()];
    return slot.occupied && slot.delivery.sequence == sequence;
  }

  void drain(std::vector<ReliableDelivery>& deliveries) {
    while (occupied(next)) {
      Slot& slot = slots[next % slots.size()];
      deliveries.push_back(slot.delivery);
      slot.occupied = false;
      --pending;
      ++next;
    }
  }

  ReliableReceiverConfig config;
  std::vector<Slot> slots;
  std::uint64_t next{config.first_sequence};
  std::size_t pending{0};
  bool recovery{false};
};

ReliableReceiver::ReliableReceiver(ReliableReceiverConfig config) : impl_(new Impl(config)) {}
ReliableReceiver::~ReliableReceiver() = default;

ReliableConsumeResult ReliableReceiver::consume(
    const ReliableMessage& input, std::vector<ReliableMessage>& responses,
    std::vector<ReliableDelivery>& deliveries) {
  responses.clear();
  deliveries.clear();
  const auto finish = [&](ReliableStatus status) {
    return ReliableConsumeResult{status, deliveries.size(), responses.size()};
  };
  if (!matches(input, impl_->config.session_id, impl_->config.stream_id)) {
    return finish(ReliableStatus::SessionMismatch);
  }
  if ((input.type != ReliableMessageType::Event &&
       input.type != ReliableMessageType::Snapshot) ||
      input.sequence == 0) {
    return finish(ReliableStatus::Invalid);
  }
  if (input.sequence < impl_->next) {
    append_ack(impl_->config.session_id, impl_->config.stream_id, impl_->next - 1U,
               impl_->config.first_sequence, responses);
    return finish(ReliableStatus::Duplicate);
  }

  if (input.type == ReliableMessageType::Snapshot) {
    for (auto& slot : impl_->slots) {
      if (slot.occupied && slot.delivery.sequence <= input.sequence) {
        slot.occupied = false;
        --impl_->pending;
      }
    }
    ReliableDelivery snapshot;
    snapshot.sequence = input.sequence;
    snapshot.snapshot = true;
    snapshot.event = input.event;
    deliveries.push_back(snapshot);
    impl_->next = input.sequence + 1U;
    impl_->recovery = false;
    impl_->drain(deliveries);
    append_ack(impl_->config.session_id, impl_->config.stream_id, impl_->next - 1U,
               impl_->config.first_sequence, responses);
    return finish(ReliableStatus::Recovered);
  }

  const std::uint64_t distance = input.sequence - impl_->next;
  if (distance >= impl_->slots.size()) {
    impl_->recovery = true;
    responses.push_back(impl_->message(ReliableMessageType::SnapshotRequest));
    responses.back().first_sequence = impl_->next;
    return finish(ReliableStatus::OutOfWindow);
  }

  Impl::Slot& slot = impl_->slots[input.sequence % impl_->slots.size()];
  if (slot.occupied) {
    return finish(ReliableStatus::Duplicate);
  }
  slot.occupied = true;
  slot.delivery.sequence = input.sequence;
  slot.delivery.snapshot = false;
  slot.delivery.event = input.event;
  ++impl_->pending;
  impl_->drain(deliveries);

  if (impl_->next <= input.sequence) {
    ReliableMessage nack = impl_->message(ReliableMessageType::Retransmit);
    nack.first_sequence = impl_->next;
    nack.last_sequence = input.sequence - 1U;
    responses.push_back(nack);
    return finish(ReliableStatus::Gap);
  }

  append_ack(impl_->config.session_id, impl_->config.stream_id, impl_->next - 1U,
             impl_->config.first_sequence, responses);
  return finish(ReliableStatus::Ok);
}

ReliableMessage ReliableReceiver::make_recovery_request() noexcept {
  impl_->recovery = true;
  ReliableMessage request = impl_->message(ReliableMessageType::SnapshotRequest);
  request.first_sequence = impl_->next;
  return request;
}

std::uint64_t ReliableReceiver::next_sequence() const noexcept { return impl_->next; }
std::uint64_t ReliableReceiver::acknowledged_sequence() const noexcept { return impl_->next - 1U; }
std::size_t ReliableReceiver::pending_events() const noexcept { return impl_->pending; }
bool ReliableReceiver::recovering() const noexcept { return impl_->recovery; }

}  // namespace md::distribution
