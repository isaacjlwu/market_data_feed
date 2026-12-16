#pragma once

// Pure (DPDK-free) decode + projection pipeline shared by the DPDK receiver
// and the host-side correctness test. Keeping this header free of DPDK lets us
// verify the exact decode path on a machine without DPDK hardware: the test
// feeds MoldUDP64 UDP payloads and checks the resulting MarketEvents /
// NormalizedTick against a direct ITCH parse.

#include <market/dpdk/moldudp_codec.h>
#include <market/ingest/itch.h>
#include <market/live/protocol.h>

#include <cstdint>
#include <cstdio>
#include <functional>
#include <span>
#include <vector>

namespace md::dpdk {

struct DecodeStats {
  std::uint32_t moldudp_messages{0};
  std::uint32_t decode_errors{0};
  md::moldudp::MoldudpStatus last_status{md::moldudp::MoldudpStatus::Ok};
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
    std::vector<md::moldudp::MoldudpMsgView> msgs;
    s.last_status = md::moldudp::parse_moldudp(udp_payload, hdr, msgs);
    if (s.last_status != md::moldudp::MoldudpStatus::Ok) {
      ++s.decode_errors;
      return s;
    }
    s.moldudp_messages = static_cast<std::uint32_t>(msgs.size());
    std::uint8_t lenbuf[2];
    for (const auto& m : msgs) {
      // ItchParser consumes a 2-byte big-endian length prefix per record; the
      // MoldUDP64 message block already carries the length, so re-emit it.
      md::moldudp::write_u16_be(lenbuf, static_cast<std::uint16_t>(m.body.size()));
      parser_.feed(lenbuf, 2);
      parser_.feed(m.body.data(), m.body.size());
    }
    return s;
  }

  const md::ItchStats& itch_stats() const { return parser_.stats(); }

 private:
  md::ItchParser parser_;
};

inline double scaled_price(std::int64_t value, std::uint32_t scale) {
  return scale == 0 ? static_cast<double>(value)
                    : static_cast<double>(value) / static_cast<double>(scale);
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
  std::snprintf(t.instrument, sizeof(t.instrument), "%u", e.instrument_id);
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
