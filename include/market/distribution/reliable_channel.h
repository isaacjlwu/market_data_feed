#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace md::distribution {

enum class ReliableMessageType : std::uint8_t {
  Event = 1,
  Ack = 2,
  Retransmit = 3,
  SnapshotRequest = 4,
  Snapshot = 5,
};

// Typed messages keep session logic independent of the byte-stream adapter.
// They can be length-framed over custom::CustomTcpClient/CustomTcpServer.
struct ReliableMessage {
  ReliableMessageType type{ReliableMessageType::Event};
  std::uint64_t session_id{0};
  std::uint32_t stream_id{0};
  std::uint64_t sequence{0};  // Event/Snapshot sequence or cumulative ACK.
  std::uint64_t first_sequence{0};  // Retransmit range or recovery start.
  std::uint64_t last_sequence{0};   // Inclusive; zero means unknown for recovery.
  MarketEvent event{};
};

// Internal TCP side-channel framing: big-endian fixed header followed by the
// fixed, native MarketEvent representation. Both peers must use the same ABI.
inline constexpr std::uint16_t kReliableWireVersion = 1;
inline constexpr std::size_t kReliableWireHeaderSize = 56;
inline constexpr std::size_t kReliableWireFrameSize =
    kReliableWireHeaderSize + sizeof(MarketEvent);

enum class ReliableDecodeStatus : std::uint8_t {
  Ok = 0,
  InvalidMagic = 1,
  InvalidVersion = 2,
  InvalidLength = 3,
  InvalidType = 4,
  InvalidField = 5,
  InvalidCrc = 6,
  Truncated = 7,
};

struct ReliableDecodeResult {
  ReliableDecodeStatus status{ReliableDecodeStatus::Ok};
  ReliableMessage message{};
};

std::size_t encode_reliable_frame(const ReliableMessage& message, std::uint8_t* output,
                                  std::size_t capacity) noexcept;
std::vector<std::uint8_t> make_reliable_frame(const ReliableMessage& message);
ReliableDecodeStatus decode_reliable_frame(const std::uint8_t* frame, std::size_t size,
                                           ReliableMessage& message) noexcept;

// Allocating TCP side-channel decoder; this is not a hot-path parser. feed()
// retains incomplete frames, returns all complete valid/invalid frames, skips
// bad complete frames, and resynchronizes after bad magic or length. finish()
// returns Truncated and clears buffered input if a final frame is incomplete.
class ReliableStreamDecoder {
 public:
  std::vector<ReliableDecodeResult> feed(const std::uint8_t* data, std::size_t size);
  std::vector<ReliableDecodeResult> feed(const std::vector<std::uint8_t>& data) {
    return feed(data.data(), data.size());
  }

  ReliableDecodeStatus finish() noexcept;
  void reset() noexcept;
  std::size_t buffered_bytes() const noexcept;

 private:
  std::vector<std::uint8_t> buffer_;
};

enum class ReliableStatus : std::uint8_t {
  Ok = 0,
  Gap = 1,
  Duplicate = 2,
  Recovered = 3,
  Backpressure = 4,
  OutOfWindow = 5,
  Unavailable = 6,
  Invalid = 7,
  SessionMismatch = 8,
};

struct ReliableSenderConfig {
  std::uint64_t session_id{1};
  std::uint32_t stream_id{0};
  std::uint64_t first_sequence{1};
  std::size_t history_capacity{1024};
  std::size_t max_retransmit{256};
};

struct ReliableReceiverConfig {
  std::uint64_t session_id{1};
  std::uint32_t stream_id{0};
  std::uint64_t first_sequence{1};
  std::size_t window_size{256};
};

struct ReliablePublishResult {
  ReliableStatus status{ReliableStatus::Ok};
  std::uint64_t sequence{0};
};

struct ReliableDelivery {
  std::uint64_t sequence{0};
  bool snapshot{false};
  MarketEvent event{};
};

struct ReliableConsumeResult {
  ReliableStatus status{ReliableStatus::Ok};
  std::size_t delivered{0};
  std::size_t responses{0};
};

class ReliableSender {
 public:
  explicit ReliableSender(ReliableSenderConfig config);
  ~ReliableSender();

  ReliableSender(const ReliableSender&) = delete;
  ReliableSender& operator=(const ReliableSender&) = delete;

  // Backpressure is returned rather than overwriting an unacknowledged event.
  ReliablePublishResult publish(const MarketEvent& event, ReliableMessage& outbound);

  // Handles Ack, Retransmit, and SnapshotRequest. Retransmit output is bounded
  // by max_retransmit. Unavailable holes are recovered by Snapshot + increments.
  ReliableStatus consume(const ReliableMessage& input,
                         std::vector<ReliableMessage>& outbound);

  std::uint64_t next_sequence() const noexcept;
  std::uint64_t acknowledged_sequence() const noexcept;
  std::uint64_t oldest_sequence() const noexcept;
  std::size_t history_size() const noexcept;
  std::size_t history_capacity() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

class ReliableReceiver {
 public:
  explicit ReliableReceiver(ReliableReceiverConfig config);
  ~ReliableReceiver();

  ReliableReceiver(const ReliableReceiver&) = delete;
  ReliableReceiver& operator=(const ReliableReceiver&) = delete;

  // Clears both output lists, emits ordered deliveries, and generates ACK/NACK
  // controls. The pending increment window is fixed at window_size.
  ReliableConsumeResult consume(const ReliableMessage& input,
                                std::vector<ReliableMessage>& responses,
                                std::vector<ReliableDelivery>& deliveries);

  ReliableMessage make_recovery_request() noexcept;
  std::uint64_t next_sequence() const noexcept;
  std::uint64_t acknowledged_sequence() const noexcept;
  std::size_t pending_events() const noexcept;
  bool recovering() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md::distribution
