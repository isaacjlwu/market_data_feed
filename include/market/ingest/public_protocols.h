#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <vector>

namespace md {

struct PublicProtocolOptions {
  std::int64_t receive_time_ns{0};
  std::uint16_t source_id{0};
  std::uint32_t channel_id{0};
  std::uint32_t price_scale{10000};
};

enum class PublicPacketStatus : std::uint8_t {
  Ok = 0,
  Truncated = 1,
  InvalidLength = 2,
  InvalidCount = 3,
};

enum class PublicMessageStatus : std::uint8_t {
  Ok = 0,
  Heartbeat = 1,
  Unsupported = 2,
  Truncated = 3,
  InvalidLength = 4,
  InvalidCount = 5,
  InvalidSide = 6,
};

struct PublicMessageResult {
  PublicMessageStatus status{PublicMessageStatus::Ok};
  // Wire metadata only; core local_sequence and storage record fields in the
  // projected MarketEvent deliberately remain at their defaults.
  std::size_t offset{0};
  std::size_t index{0};
  std::size_t available_bytes{0};
  std::uint16_t message_type{0};
  std::uint16_t message_size{0};
  std::uint16_t expected_size{0};
  std::uint16_t block_length{0};
  std::uint16_t schema_id{0};
  std::uint16_t schema_version{0};
  std::uint32_t packet_sequence{0};
  std::int64_t message_sequence{kUnavailableSequence};
  std::int64_t symbol_sequence{kUnavailableSequence};

  // Arca order messages expose their raw Time Reference nanosecond offset here;
  // it is not an absolute exchange timestamp. Other decoded messages use their
  // available source or packet sending time.
  std::int64_t source_time_ns{kUnavailableSequence};

  bool has_event{false};
  MarketEvent event{};
};

struct PublicPacketResult {
  Protocol protocol{Protocol::Custom};
  PublicPacketStatus status{PublicPacketStatus::Ok};
  std::uint16_t declared_packet_size{0};
  std::uint8_t declared_message_count{0};
  std::uint32_t packet_sequence{0};
  std::uint32_t send_time_seconds{0};
  std::uint32_t send_time_nanoseconds{0};
  std::uint64_t sending_time_ns{0};
  std::vector<PublicMessageResult> messages;
};

// Decode exactly one NYSE Arca XDP Integrated v1.16b packet. Message types
// 100, 101, 102, 103 and 220 are projected; other types are Unsupported and
// are skipped using their declared MsgSize. Arca data events use Session continuity
// and unavailable source_sequence because SeqNum is packet-scoped; callers can
// reorder with the preserved packet/symbol metadata. A valid packet heartbeat
// produces one synthetic message result even though NumberMsgs is zero.
PublicPacketResult decode_arca_xdp_packet(
    const void* data, std::size_t size,
    const PublicProtocolOptions& options = {});

// Decode exactly one CME MDP3 packet with a 12-byte sequence/sendingTime header
// and two-byte Message Size framing. This bounded subset recognizes SBE
// Heartbeat12; all other templates are reported as Unsupported.
PublicPacketResult decode_cme_mdp3_packet(
    const void* data, std::size_t size,
    const PublicProtocolOptions& options = {});

}  // namespace md
