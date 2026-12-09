#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace md::preprocess {

struct SessionWindow {
  std::int64_t start_ns{0};
  std::int64_t end_ns{0};
};

enum class TradingPhase : std::uint8_t { Closed = 0, Trading = 1, Halted = 2 };
enum class PriceLimitState : std::uint8_t {
  None = 0,
  AtUpper = 1,
  AtLower = 2,
  BeyondUpper = 3,
  BeyondLower = 4,
};

enum class TradingFlag : std::uint16_t {
  None = 0,
  SessionOpen = 1U << 0,
  Halted = 1U << 1,
  AtUpperLimit = 1U << 2,
  AtLowerLimit = 1U << 3,
  UpperLimitBreached = 1U << 4,
  LowerLimitBreached = 1U << 5,
  Tradable = 1U << 6,
};

constexpr TradingFlag operator|(TradingFlag lhs, TradingFlag rhs) {
  return static_cast<TradingFlag>(static_cast<std::uint16_t>(lhs) |
                                  static_cast<std::uint16_t>(rhs));
}
constexpr TradingFlag& operator|=(TradingFlag& lhs, TradingFlag rhs) {
  lhs = lhs | rhs;
  return lhs;
}
constexpr bool has_flag(TradingFlag value, TradingFlag flag) {
  return (static_cast<std::uint16_t>(value) & static_cast<std::uint16_t>(flag)) != 0;
}

enum class TradingStateStatus : std::uint8_t {
  Ok = 0,
  UnknownInstrument = 1,
  InvalidTime = 2,
  InvalidLimits = 3,
};

struct TradingStateResult {
  TradingStateStatus status{TradingStateStatus::UnknownInstrument};
  std::uint32_t instrument_id{0};
  std::int64_t timestamp_ns{kUnavailableSequence};
  TradingPhase phase{TradingPhase::Closed};
  PriceLimitState limit_state{PriceLimitState::None};
  TradingFlag flags{TradingFlag::None};
  std::int64_t upper_limit{0};
  std::int64_t lower_limit{0};

  bool accepted() const noexcept { return status == TradingStateStatus::Ok; }
  bool session_open() const noexcept { return has_flag(flags, TradingFlag::SessionOpen); }
  bool halted() const noexcept { return has_flag(flags, TradingFlag::Halted); }
  bool tradable() const noexcept { return has_flag(flags, TradingFlag::Tradable); }
};

// Session windows are absolute nanosecond intervals [start, end), allowing lunch
// breaks and multiple trading days to be configured without a calendar library.
// InstrumentState codes H/P halt and T/R resume; Quote/InstrumentState limit
// fields update the configured limits when nonzero.
class TradingStateTracker {
 public:
  TradingStateTracker(std::size_t instrument_capacity,
                      std::size_t session_capacity_per_instrument);

  bool configure(std::uint32_t instrument_id, std::span<const SessionWindow> sessions,
                 std::int64_t upper_limit = 0, std::int64_t lower_limit = 0) noexcept;
  bool set_limits(std::uint32_t instrument_id, std::int64_t upper_limit,
                  std::int64_t lower_limit) noexcept;
  bool set_halted(std::uint32_t instrument_id, bool halted) noexcept;
  TradingStateResult evaluate(const MarketEvent& event) noexcept;
  std::size_t size() const noexcept { return size_; }

 private:
  struct State {
    bool active{false};
    bool halted{false};
    std::uint32_t instrument_id{0};
    std::int64_t upper_limit{0};
    std::int64_t lower_limit{0};
    std::size_t session_count{0};
    std::vector<SessionWindow> sessions;
  };

  State* find(std::uint32_t instrument_id) noexcept;
  const State* find(std::uint32_t instrument_id) const noexcept;

  std::size_t session_capacity_;
  std::size_t size_{0};
  std::vector<State> states_;
};

}  // namespace md::preprocess
