#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <vector>

namespace md::preprocess {

namespace detail {
__extension__ typedef unsigned __int128 PreprocessUint128;
}

struct Bar {
  std::uint32_t instrument_id{0};
  std::int64_t start_ns{0};
  std::int64_t end_ns{0};
  std::int64_t open{0};
  std::int64_t high{0};
  std::int64_t low{0};
  std::int64_t close{0};
  std::int64_t volume{0};
  std::int64_t turnover{0};
  std::uint64_t turnover_remainder{0};
  std::uint64_t turnover_denominator{1};
  std::uint64_t trade_count{0};
};

struct Vwap {
  bool valid{false};
  std::int64_t price{0};
  std::uint64_t remainder{0};
  std::int64_t volume{0};
  std::int64_t turnover{0};
  std::uint64_t turnover_remainder{0};
  std::uint64_t turnover_denominator{1};
};

enum class AggregateStatus : std::uint8_t {
  Updated = 0,
  BarClosed = 1,
  IgnoredCancel = 2,
  InvalidTrade = 3,
  OutOfOrderTrade = 4,
  ScaleMismatch = 5,
  CapacityExceeded = 6,
  NumericOverflow = 7,
};

struct AggregateResult {
  AggregateStatus status{AggregateStatus::InvalidTrade};
  std::uint32_t instrument_id{0};
  bool has_closed_bar{false};
  Bar closed_bar{};

  bool accepted() const noexcept {
    return status == AggregateStatus::Updated || status == AggregateStatus::BarClosed ||
           status == AggregateStatus::IgnoredCancel;
  }
  bool updated() const noexcept {
    return status == AggregateStatus::Updated || status == AggregateStatus::BarClosed;
  }
};

// Bars use [start_ns, end_ns) and empty periods are skipped. Prices and volumes
// remain in MarketEvent integer units. Turnover is floor(price * quantity *
// amount_scale / (price_scale * quantity_scale)); its exact rational remainder
// is exposed. Cumulative VWAP is floor(sum(price * quantity) / sum(quantity)),
// with the integer numerator remainder exposed alongside the denominator volume.
class TradeAggregator {
 public:
  TradeAggregator(std::size_t instrument_capacity, std::int64_t period_ns);

  AggregateResult apply(const MarketEvent& event) noexcept;
  bool flush(std::uint32_t instrument_id, Bar& bar) noexcept;
  const Bar* current(std::uint32_t instrument_id) const noexcept;
  bool cumulative(std::uint32_t instrument_id, Vwap& value) const noexcept;
  std::int64_t period_ns() const noexcept { return period_ns_; }
  std::size_t size() const noexcept { return size_; }

 private:
  struct State {
    bool active{false};
    bool has_current{false};
    bool has_last_time{false};
    std::uint32_t instrument_id{0};
    std::uint32_t price_scale{0};
    std::uint32_t quantity_scale{0};
    std::uint32_t amount_scale{0};
    std::uint64_t turnover_denominator{1};
    std::int64_t last_time_ns{0};
    std::int64_t cumulative_volume{0};
    Bar current_bar{};
    detail::PreprocessUint128 current_turnover_numerator{0};
    detail::PreprocessUint128 vwap_numerator{0};
    detail::PreprocessUint128 cumulative_turnover_numerator{0};
  };

  State* find(std::uint32_t instrument_id) noexcept;
  const State* find(std::uint32_t instrument_id) const noexcept;
  State* acquire(std::uint32_t instrument_id) noexcept;
  static Bar materialize(const State& state) noexcept;

  std::int64_t period_ns_;
  std::size_t size_{0};
  std::vector<State> states_;
};

}  // namespace md::preprocess
