#pragma once

// SDK-path ingress-latency matcher (DPDK-free). The start timestamp comes from
// a TC-ingress eBPF program that exports one event per market-data packet
// (`bpf_ktime_get_ns()` at physical-NIC ingress, CLOCK_MONOTONIC). The end is
// NormalizedTick.published_mono_ns (also CLOCK_MONOTONIC), so the difference is
// directly comparable with the DPDK path's `published - wire_arrival`.
//
// This header is pure: it accepts ingress events from any source (the real BPF
// ring buffer in apps/sdk_ingress_latency.cpp, or a synthetic feed in the
// unit test), so the matching + percentile math is verifiable on a machine
// without BPF hardware.

#include <algorithm>
#include <cstdint>
#include <deque>
#include <string>
#include <vector>

namespace md::bench {

enum class IngressMatchMode {
  Ordinal,         // Nth tick <-> Nth ingress packet (exact for controlled
                   // replay that emits one FTD frame per TCP segment)
  TimeProximity,   // each tick <-> most recent ingress before publish, within
                   // a lookback window (conservative; needs no FTD parsing)
};

struct IngressEvent {
  std::int64_t rx_mono_ns{0};  // bpf_ktime_get_ns() at NIC ingress
  std::uint32_t len{0};
  std::uint32_t payload_hash{0};
  std::uint64_t seq{0};  // assigned by the matcher in arrival order
};

struct IngressLatencyStats {
  std::uint64_t ingress_events{0};
  std::uint64_t ticks_seen{0};
  std::uint64_t matched{0};
  std::uint64_t unmatched{0};
  std::vector<std::int64_t> samples;  // published - ingress, ns

  std::int64_t percentile(double p) const {
    if (samples.empty()) return 0;
    const auto idx = std::min<std::size_t>(
        samples.size() - 1,
        static_cast<std::size_t>(p * static_cast<double>(samples.size())));
    return samples[idx];
  }
  std::int64_t min() const { return samples.empty() ? 0 : samples.front(); }
  std::int64_t max() const { return samples.empty() ? 0 : samples.back(); }
};

class IngressLatencyMatcher {
 public:
  explicit IngressLatencyMatcher(IngressMatchMode mode = IngressMatchMode::Ordinal,
                                 std::int64_t max_lookback_ns = 10'000'000)
      : mode_(mode), max_lookback_ns_(max_lookback_ns) {}

  void set_mode(IngressMatchMode mode) { mode_ = mode; }

  void on_ingress(std::int64_t rx_mono_ns, std::uint32_t len = 0,
                  std::uint32_t payload_hash = 0) {
    IngressEvent e;
    e.rx_mono_ns = rx_mono_ns;
    e.len = len;
    e.payload_hash = payload_hash;
    e.seq = next_seq_++;
    recent_.push_back(e);
    ++stats_.ingress_events;
    // Bound memory for time-proximity mode.
    while (recent_.size() > kMaxRecent) recent_.pop_front();
  }

  // Returns the matched ingress seq for the tick (or -1 if unmatched).
  std::int64_t on_tick(std::int64_t published_mono_ns) {
    ++ticks_seen_;
    ++stats_.ticks_seen;
    const std::int64_t seq = [&]() -> std::int64_t {
      if (mode_ == IngressMatchMode::Ordinal) {
        // tick_index (0-based) matches ingress seq of the same index.
        const std::uint64_t want = ticks_seen_ - 1;
        for (const auto& e : recent_) {
          if (e.seq == want) return static_cast<std::int64_t>(e.seq);
        }
        return -1;
      }
      // TimeProximity: latest ingress with rx <= published, within lookback.
      std::int64_t best = -1;
      std::int64_t best_rx = -1;
      for (const auto& e : recent_) {
        if (e.rx_mono_ns <= published_mono_ns &&
            published_mono_ns - e.rx_mono_ns <= max_lookback_ns_ &&
            e.rx_mono_ns > best_rx) {
          best_rx = e.rx_mono_ns;
          best = static_cast<std::int64_t>(e.seq);
        }
      }
      return best;
    }();

    if (seq >= 0) {
      std::int64_t rx = 0;
      for (const auto& e : recent_) {
        if (e.seq == static_cast<std::uint64_t>(seq)) {
          rx = e.rx_mono_ns;
          break;
        }
      }
      stats_.samples.push_back(published_mono_ns - rx);
      ++stats_.matched;
      return seq;
    }
    ++stats_.unmatched;
    return -1;
  }

  IngressLatencyStats snapshot() const {
    IngressLatencyStats s = stats_;
    std::sort(s.samples.begin(), s.samples.end());
    return s;
  }

  static std::string mode_name(IngressMatchMode m) {
    return m == IngressMatchMode::Ordinal ? "ordinal" : "time_proximity";
  }

 private:
  static constexpr std::size_t kMaxRecent = 1 << 16;
  IngressMatchMode mode_;
  std::int64_t max_lookback_ns_;
  std::uint64_t next_seq_{0};
  std::uint64_t ticks_seen_{0};
  std::deque<IngressEvent> recent_;
  IngressLatencyStats stats_;
};

}  // namespace md::bench
