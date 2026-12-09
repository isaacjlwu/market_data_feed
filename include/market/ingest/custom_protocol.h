#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace md::custom {

inline constexpr std::uint32_t kMagic = 0x4D444B46U;  // "MDKF"
inline constexpr std::uint8_t kVersion = 1;
inline constexpr std::size_t kHeaderSize = 36;
inline constexpr std::size_t kCrcSize = 4;
inline constexpr std::size_t kHeartbeatFrameSize = kHeaderSize + kCrcSize;
inline constexpr std::size_t kTradeFrameSize = 96;
inline constexpr std::size_t kSnapshotLevels = 5;
inline constexpr std::size_t kSnapshotFrameSize = 216;
inline constexpr std::size_t kMaxFrameSize = 4096;

enum class MessageType : std::uint8_t { Heartbeat = 1, Trade = 2, Snapshot = 3 };
enum class DecodeStatus : std::uint8_t { Ok = 0, Duplicate = 1, Gap = 2 };

struct Frame {
  MessageType type{MessageType::Heartbeat};
  std::uint32_t channel_id{0};
  std::uint64_t sequence{0};
  std::int64_t exchange_ts_ns{kUnavailableSequence};
  std::int64_t send_mono_ns{kUnavailableSequence};
  MarketEvent event{};
};

struct DecodedFrame {
  DecodeStatus status{DecodeStatus::Ok};
  Frame frame{};
};

struct DecodeStats {
  std::uint64_t decoded_frames{0};
  std::uint64_t trade_frames{0};
  std::uint64_t snapshot_frames{0};
  std::uint64_t heartbeat_frames{0};
  std::uint64_t duplicate_frames{0};
  std::uint64_t gap_frames{0};
  std::uint64_t invalid_magic{0};
  std::uint64_t invalid_version{0};
  std::uint64_t invalid_type{0};
  std::uint64_t invalid_length{0};
  std::uint64_t invalid_field{0};
  std::uint64_t invalid_crc{0};
  std::uint64_t bytes_discarded{0};
};

std::uint32_t crc32(const std::uint8_t* data, std::size_t size) noexcept;

class CustomEncoder {
 public:
  explicit CustomEncoder(std::uint32_t channel_id, std::uint64_t first_sequence = 1)
      : channel_id_(channel_id), next_sequence_(first_sequence) {}

  std::vector<std::uint8_t> encode_heartbeat(std::int64_t exchange_ts_ns,
                                              std::int64_t send_mono_ns) const;
  std::vector<std::uint8_t> encode_trade(const MarketEvent& event);
  std::vector<std::uint8_t> encode_snapshot(const MarketEvent& event);

  std::uint64_t next_sequence() const noexcept { return next_sequence_; }
  void set_next_sequence(std::uint64_t sequence) noexcept { next_sequence_ = sequence; }
  std::uint32_t channel_id() const noexcept { return channel_id_; }

 private:
  std::uint32_t channel_id_;
  std::uint64_t next_sequence_;
};

class CustomDecoder {
 public:
  using FrameCallback = std::function<void(const DecodedFrame&)>;
  using WireBytesCallback =
      std::function<void(const std::uint8_t*, std::size_t, const DecodedFrame&)>;
  using RawFrameCallback = void (*)(void*, const DecodedFrame&);

  explicit CustomDecoder(std::uint64_t first_sequence = 1) : first_sequence_(first_sequence) {}

  template <typename Callback>
  std::size_t feed(const std::uint8_t* data, std::size_t size, Callback&& callback) {
    using CallbackType = std::decay_t<Callback>;
    CallbackType* callback_ptr = &callback;
    return feed(data, size,
                [](void* context, const DecodedFrame& frame) {
                  (*static_cast<CallbackType*>(context))(frame);
                },
                callback_ptr);
  }
  std::size_t feed(const std::uint8_t* data, std::size_t size,
                   RawFrameCallback callback, void* context);
  std::vector<DecodedFrame> feed(const std::uint8_t* data, std::size_t size);
  std::vector<DecodedFrame> feed(const std::vector<std::uint8_t>& data) {
    return feed(data.data(), data.size());
  }

  void set_wire_bytes_callback(WireBytesCallback callback) {
    wire_bytes_callback_ = std::move(callback);
  }
  void set_expected_sequence(std::uint32_t channel_id, std::uint64_t expected);
  std::uint64_t expected_sequence(std::uint32_t channel_id) const;
  void reset();

  const DecodeStats& stats() const noexcept { return stats_; }
  std::size_t buffered_bytes() const noexcept { return buffer_.size(); }

 private:
  std::uint64_t first_sequence_;
  WireBytesCallback wire_bytes_callback_;
  std::unordered_map<std::uint32_t, std::uint64_t> expected_by_channel_;
  std::vector<std::uint8_t> buffer_;
  DecodeStats stats_{};
};

}  // namespace md::custom
