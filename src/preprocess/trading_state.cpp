#include "market/preprocess/trading_state.h"

#include <algorithm>
#include <stdexcept>

namespace md::preprocess {
namespace {

bool valid_limits(std::int64_t upper, std::int64_t lower) {
  return upper >= 0 && lower >= 0 && (upper == 0 || lower == 0 || upper >= lower);
}

}  // namespace

TradingStateTracker::TradingStateTracker(std::size_t instrument_capacity,
                                         std::size_t session_capacity_per_instrument)
    : session_capacity_(session_capacity_per_instrument), states_(instrument_capacity) {
  if (instrument_capacity == 0 || session_capacity_per_instrument == 0) {
    throw std::invalid_argument("invalid trading state configuration");
  }
  for (auto& state : states_) {
    state.sessions.resize(session_capacity_);
  }
}

TradingStateTracker::State* TradingStateTracker::find(std::uint32_t instrument_id) noexcept {
  for (auto& state : states_) {
    if (state.active && state.instrument_id == instrument_id) {
      return &state;
    }
  }
  return nullptr;
}

const TradingStateTracker::State* TradingStateTracker::find(
    std::uint32_t instrument_id) const noexcept {
  for (const auto& state : states_) {
    if (state.active && state.instrument_id == instrument_id) {
      return &state;
    }
  }
  return nullptr;
}

bool TradingStateTracker::configure(std::uint32_t instrument_id,
                                    std::span<const SessionWindow> sessions,
                                    std::int64_t upper_limit,
                                    std::int64_t lower_limit) noexcept {
  if (instrument_id == 0 || sessions.size() > session_capacity_ ||
      !valid_limits(upper_limit, lower_limit)) {
    return false;
  }
  for (const auto& session : sessions) {
    if (session.start_ns < 0 || session.end_ns <= session.start_ns) {
      return false;
    }
  }

  State* state = find(instrument_id);
  bool added = false;
  if (state == nullptr) {
    for (auto& candidate : states_) {
      if (!candidate.active) {
        state = &candidate;
        added = true;
        break;
      }
    }
  }
  if (state == nullptr) {
    return false;
  }
  std::copy(sessions.begin(), sessions.end(), state->sessions.begin());
  state->active = true;
  state->instrument_id = instrument_id;
  state->upper_limit = upper_limit;
  state->lower_limit = lower_limit;
  state->halted = false;
  state->session_count = sessions.size();
  if (added) {
    ++size_;
  }
  return true;
}

bool TradingStateTracker::set_limits(std::uint32_t instrument_id, std::int64_t upper_limit,
                                     std::int64_t lower_limit) noexcept {
  auto* state = find(instrument_id);
  if (state == nullptr || !valid_limits(upper_limit, lower_limit)) {
    return false;
  }
  state->upper_limit = upper_limit;
  state->lower_limit = lower_limit;
  return true;
}

bool TradingStateTracker::set_halted(std::uint32_t instrument_id, bool halted) noexcept {
  auto* state = find(instrument_id);
  if (state == nullptr) {
    return false;
  }
  state->halted = halted;
  return true;
}

TradingStateResult TradingStateTracker::evaluate(const MarketEvent& event) noexcept {
  TradingStateResult result;
  result.instrument_id = event.instrument_id;
  auto* state = find(event.instrument_id);
  if (state == nullptr) {
    return result;
  }
  const auto timestamp = event.exchange_time_ns >= 0 ? event.exchange_time_ns
                                                     : event.receive_time_ns;
  result.timestamp_ns = timestamp;
  result.upper_limit = state->upper_limit;
  result.lower_limit = state->lower_limit;
  if (timestamp < 0) {
    result.status = TradingStateStatus::InvalidTime;
    return result;
  }

  const auto upper = event.upper_limit_price > 0 ? event.upper_limit_price : state->upper_limit;
  const auto lower = event.lower_limit_price > 0 ? event.lower_limit_price : state->lower_limit;
  if (event.upper_limit_price < 0 || event.lower_limit_price < 0 ||
      !valid_limits(upper, lower)) {
    result.status = TradingStateStatus::InvalidLimits;
    return result;
  }
  state->upper_limit = upper;
  state->lower_limit = lower;
  result.upper_limit = upper;
  result.lower_limit = lower;

  if (event.kind == EventKind::InstrumentState) {
    if (event.state_code == 'H' || event.state_code == 'P') {
      state->halted = true;
    } else if (event.state_code == 'T' || event.state_code == 'R') {
      state->halted = false;
    }
  }

  bool session_open = false;
  for (std::size_t i = 0; i < state->session_count; ++i) {
    const auto& session = state->sessions[i];
    if (timestamp >= session.start_ns && timestamp < session.end_ns) {
      session_open = true;
      break;
    }
  }
  if (session_open) {
    result.flags |= TradingFlag::SessionOpen;
  }
  if (state->halted) {
    result.flags |= TradingFlag::Halted;
  }
  result.phase = !session_open ? TradingPhase::Closed
                               : (state->halted ? TradingPhase::Halted : TradingPhase::Trading);

  bool at_upper = false;
  bool at_lower = false;
  bool beyond_upper = false;
  bool beyond_lower = false;
  auto observe = [&](std::int64_t price) {
    if (price <= 0) {
      return;
    }
    if (upper > 0) {
      at_upper = at_upper || price == upper;
      beyond_upper = beyond_upper || price > upper;
    }
    if (lower > 0) {
      at_lower = at_lower || price == lower;
      beyond_lower = beyond_lower || price < lower;
    }
  };
  observe(event.kind == EventKind::Trade ? event.trade_price : event.last_price);
  if (event.kind == EventKind::Quote && event.depth > 0) {
    observe(event.bid_prices[0]);
    observe(event.ask_prices[0]);
  }
  if (at_upper) {
    result.flags |= TradingFlag::AtUpperLimit;
  }
  if (at_lower) {
    result.flags |= TradingFlag::AtLowerLimit;
  }
  if (beyond_upper) {
    result.flags |= TradingFlag::UpperLimitBreached;
  }
  if (beyond_lower) {
    result.flags |= TradingFlag::LowerLimitBreached;
  }
  if (beyond_upper) {
    result.limit_state = PriceLimitState::BeyondUpper;
  } else if (beyond_lower) {
    result.limit_state = PriceLimitState::BeyondLower;
  } else if (at_upper) {
    result.limit_state = PriceLimitState::AtUpper;
  } else if (at_lower) {
    result.limit_state = PriceLimitState::AtLower;
  }
  if (session_open && !state->halted) {
    result.flags |= TradingFlag::Tradable;
  }
  result.status = TradingStateStatus::Ok;
  return result;
}

}  // namespace md::preprocess
