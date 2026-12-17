#pragma once

// Pure (DPDK-free) decode + projection pipeline shared by the DPDK receiver
// and the host-side correctness test. Keeping this header free of DPDK lets us
// verify the exact decode path on a machine without DPDK hardware: the test
// feeds MoldUDP64 UDP payloads and checks the resulting MarketEvents /
// NormalizedTick against a direct ITCH parse.

#include <market/dpdk/moldudp_codec.h>
#include <market/ingest/itch.h>
#include <market/live/protocol.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <functional>
#include <span>
#include <vector>

namespace md::dpdk {

struct DecodeStats {
  std::uint32_t moldudp_messages{0};
  std::uint32_t decode_errors{0};
  md::moldudp::MoldudpStatus last_status{md::moldudp::MoldudpStatus::Ok};
};

// MoldUDP64 per-packet sequence continuity. `gaps`/`missing` mean the stream
// skipped forward (packets lost between NIC and the decoder); `restarts` means
// the sequence went backwards or the session changed, which is what a looped
// replay does at the start of every pass and must not be counted as loss.
struct MoldudpSeqStats {
  std::uint64_t packets{0};
  std::uint64_t gaps{0};
  std::uint64_t missing{0};
  std::uint64_t restarts{0};
};

// Where the per-datagram decode time goes: MoldUDP64 framing (header parse +
// message-length walk) versus ITCH parsing, which includes the per-message
// MarketEvent callback copies. Filled only when set_timing(true).
struct DecodeTiming {
  std::uint64_t moldudp_ns{0};
  std::uint64_t feed_ns{0};
};

// MoldUDP64 UDP payload -> ITCH messages -> MarketEvents (via ItchParser).
// One instance holds a single streaming ItchParser, so it must be used serially
// (one RX queue, or the test thread).
class MoldudpItchDecoder {
 public:
  explicit MoldudpItchDecoder(md::ItchParser::EventCallback on_event = {})
      : parser_(/*message=*/{}, std::move(on_event), /*error=*/{}) {}

  DecodeStats decode(std::span<const std::uint8_t> udp_payload) {
    DecodeStats s;
    md::moldudp::MoldudpHeader hdr;
    const auto t0 = timing_ ? clock_t::now() : clock_t::time_point{};
    s.last_status = md::moldudp::parse_moldudp(udp_payload, hdr, msgs_);
    const auto t1 = timing_ ? clock_t::now() : clock_t::time_point{};
    if (timing_) last_timing_.moldudp_ns = ns_between(t0, t1);
    if (s.last_status != md::moldudp::MoldudpStatus::Ok) {
      ++s.decode_errors;
      return s;
    }
    s.moldudp_messages = static_cast<std::uint32_t>(msgs_.size());
    track_sequence(hdr);
    std::uint8_t lenbuf[2];
    for (const auto& m : msgs_) {
      // ItchParser consumes a 2-byte big-endian length prefix per record; the
      // MoldUDP64 message block already carries the length, so re-emit it.
      md::moldudp::write_u16_be(lenbuf, static_cast<std::uint16_t>(m.body.size()));
      parser_.feed(lenbuf, 2);
      parser_.feed(m.body.data(), m.body.size());
    }
    if (timing_) last_timing_.feed_ns = ns_between(t1, clock_t::now());
    return s;
  }

  const md::ItchStats& itch_stats() const { return parser_.stats(); }
  const MoldudpSeqStats& seq_stats() const { return seq_stats_; }
  const DecodeTiming& last_timing() const { return last_timing_; }
  void set_timing(bool on) noexcept { timing_ = on; }

 private:
  using clock_t = std::chrono::steady_clock;
  static std::uint64_t ns_between(clock_t::time_point a, clock_t::time_point b) {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count());
  }

  void track_sequence(const md::moldudp::MoldudpHeader& hdr) noexcept {
    ++seq_stats_.packets;
    const bool same_session =
        have_seq_ && std::memcmp(session_.data(), hdr.session.data(), session_.size()) == 0;
    if (!same_session) {
      if (have_seq_) ++seq_stats_.restarts;  // new session id mid-stream
      session_ = hdr.session;
    } else if (hdr.sequence > next_seq_) {
      ++seq_stats_.gaps;
      seq_stats_.missing += hdr.sequence - next_seq_;
    } else if (hdr.sequence < next_seq_) {
      // Looped pcap / rewind: a backwards jump is a restart, not packet loss.
      ++seq_stats_.restarts;
    }
    next_seq_ = hdr.sequence + hdr.message_count;
    have_seq_ = true;
  }

  md::ItchParser parser_;
  // Reused across datagrams: a fresh vector per packet would heap-allocate
  // ~48 views on the receive hot path.
  std::vector<md::moldudp::MoldudpMsgView> msgs_;

  MoldudpSeqStats seq_stats_;
  DecodeTiming last_timing_;
  bool timing_{false};
  std::array<char, 10> session_{};
  std::uint64_t next_seq_{0};
  bool have_seq_{false};
};

inline double scaled_price(std::int64_t value, std::uint32_t scale) {
  return scale == 0 ? static_cast<double>(value)
                    : static_cast<double>(value) / static_cast<double>(scale);
}

// Unsigned decimal into a fixed buffer, without snprintf. This runs once per
// tick on the DPDK hot path, where glibc's formatted output costs hundreds of
// nanoseconds. `out` must hold at least 11 bytes (10 digits + NUL).
inline void write_u32_decimal(char* out, std::uint32_t value) {
  char tmp[10];
  std::size_t n = 0;
  do {
    tmp[n++] = static_cast<char>('0' + (value % 10));
    value /= 10;
  } while (value != 0);
  for (std::size_t i = 0; i < n; ++i) out[i] = tmp[n - 1 - i];
  out[n] = '\0';
}

// Project an ITCH MarketEvent onto the shared NormalizedTick contract and stamp
// the wire-arrival provenance. `instrument_id` is rendered as text because the
// ITCH MarketEvent does not carry the 8-char symbol (that lives in the 'R'
// Stock Directory message); a production feed can keep a stock_locate->symbol
// map and override tick.instrument afterward.
inline live::NormalizedTick to_normalized(const md::MarketEvent& e,
                                          std::uint64_t tick_id,
                                          std::uint64_t instrument_sequence,
                                          std::int64_t callback_mono_ns,
                                          std::int64_t wire_arrival_mono_ns,
                                          live::ArrivalMode mode) {
  live::NormalizedTick t{};
  t.tick_id = tick_id;
  t.instrument_sequence = instrument_sequence;
  t.callback_mono_ns = callback_mono_ns;
  t.exchange_time_ns = e.exchange_time_ns;
  write_u32_decimal(t.instrument, e.instrument_id);
  t.last_price = scaled_price(e.last_price != 0 ? e.last_price : e.trade_price, e.price_scale);
  t.bid_price = scaled_price(e.bid_prices[0], e.price_scale);
  t.ask_price = scaled_price(e.ask_prices[0], e.price_scale);
  t.bid_volume = static_cast<std::int32_t>(e.bid_quantities[0]);
  t.ask_volume = static_cast<std::int32_t>(e.ask_quantities[0]);
  t.volume = e.total_volume;
  t.turnover = scaled_price(e.total_turnover, e.amount_scale);
  t.open_interest = static_cast<double>(e.open_interest);
  t.upper_limit = scaled_price(e.upper_limit_price, e.price_scale);
  t.lower_limit = scaled_price(e.lower_limit_price, e.price_scale);
  t.wire_arrival_mono_ns = wire_arrival_mono_ns;
  t.arrival_mode = static_cast<std::uint8_t>(mode);
  return t;
}

}  // namespace md::dpdk
