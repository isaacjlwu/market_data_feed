#include "market/preprocess/aggregate.h"

#include <algorithm>
#include <limits>
#include <stdexcept>

namespace md::preprocess {
namespace {

using Uint128 = detail::PreprocessUint128;

constexpr Uint128 uint128_max() {
  return ~static_cast<Uint128>(0);
}

bool multiply(Uint128 value, std::uint64_t factor, Uint128& result) {
  if (factor != 0 && value > uint128_max() / factor) {
    return false;
  }
  result = value * factor;
  return true;
}

bool add(Uint128 lhs, Uint128 rhs, Uint128& result) {
  if (lhs > uint128_max() - rhs) {
    return false;
  }
  result = lhs + rhs;
  return true;
}

bool fits_int64(Uint128 value) {
  return value <= static_cast<Uint128>(std::numeric_limits<std::int64_t>::max());
}

}  // namespace

TradeAggregator::TradeAggregator(std::size_t instrument_capacity, std::int64_t period_ns)
    : period_ns_(period_ns), states_(instrument_capacity) {
  if (instrument_capacity == 0 || period_ns <= 0) {
    throw std::invalid_argument("invalid trade aggregator configuration");
  }
}

TradeAggregator::State* TradeAggregator::find(std::uint32_t instrument_id) noexcept {
  for (auto& state : states_) {
    if (state.active && state.instrument_id == instrument_id) {
      return &state;
    }
  }
  return nullptr;
}

const TradeAggregator::State* TradeAggregator::find(
    std::uint32_t instrument_id) const noexcept {
  for (const auto& state : states_) {
    if (state.active && state.instrument_id == instrument_id) {
      return &state;
    }
  }
  return nullptr;
}

TradeAggregator::State* TradeAggregator::acquire(std::uint32_t instrument_id) noexcept {
  if (auto* state = find(instrument_id)) {
    return state;
  }
  for (auto& state : states_) {
    if (!state.active) {
      state = State{};
      state.active = true;
      state.instrument_id = instrument_id;
      ++size_;
      return &state;
    }
  }
  return nullptr;
}

Bar TradeAggregator::materialize(const State& state) noexcept {
  Bar bar = state.current_bar;
  const auto turnover = state.current_turnover_numerator / state.turnover_denominator;
  bar.turnover = static_cast<std::int64_t>(turnover);
  bar.turnover_remainder = static_cast<std::uint64_t>(
      state.current_turnover_numerator % state.turnover_denominator);
  bar.turnover_denominator = state.turnover_denominator;
  return bar;
}

AggregateResult TradeAggregator::apply(const MarketEvent& event) noexcept {
  AggregateResult result;
  result.instrument_id = event.instrument_id;
  if (event.kind != EventKind::Trade || event.instrument_id == 0 ||
      event.trade_price < 0 || event.trade_quantity < 0) {
    result.status = AggregateStatus::InvalidTrade;
    return result;
  }
  if (event.order_action == OrderAction::Cancel) {
    result.status = AggregateStatus::IgnoredCancel;
    return result;
  }
  if (event.trade_price <= 0 || event.trade_quantity <= 0 || event.price_scale == 0 ||
      event.quantity_scale == 0 || event.amount_scale == 0) {
    result.status = AggregateStatus::InvalidTrade;
    return result;
  }
  const auto timestamp = event.exchange_time_ns >= 0 ? event.exchange_time_ns
                                                     : event.receive_time_ns;
  if (timestamp < 0) {
    result.status = AggregateStatus::InvalidTrade;
    return result;
  }

  State* state = find(event.instrument_id);
  if (state != nullptr &&
      (state->price_scale != event.price_scale ||
       state->quantity_scale != event.quantity_scale ||
       state->amount_scale != event.amount_scale)) {
    result.status = AggregateStatus::ScaleMismatch;
    return result;
  }
  if (state != nullptr && state->has_last_time && timestamp < state->last_time_ns) {
    result.status = AggregateStatus::OutOfOrderTrade;
    return result;
  }

  State next;
  if (state != nullptr) {
    next = *state;
  } else {
    next.active = true;
    next.instrument_id = event.instrument_id;
    next.price_scale = event.price_scale;
    next.quantity_scale = event.quantity_scale;
    next.amount_scale = event.amount_scale;
    next.turnover_denominator = static_cast<std::uint64_t>(event.price_scale) *
                                static_cast<std::uint64_t>(event.quantity_scale);
  }

  Uint128 raw_value = 0;
  Uint128 trade_turnover = 0;
  if (!multiply(static_cast<Uint128>(event.trade_price),
                static_cast<std::uint64_t>(event.trade_quantity), raw_value) ||
      !multiply(raw_value, event.amount_scale, trade_turnover)) {
    result.status = AggregateStatus::NumericOverflow;
    return result;
  }
  Uint128 accumulated = 0;
  if (!add(next.vwap_numerator, raw_value, accumulated)) {
    result.status = AggregateStatus::NumericOverflow;
    return result;
  }
  next.vwap_numerator = accumulated;
  if (!add(next.cumulative_turnover_numerator, trade_turnover, accumulated)) {
    result.status = AggregateStatus::NumericOverflow;
    return result;
  }
  const auto cumulative_turnover = accumulated / next.turnover_denominator;
  if (!fits_int64(cumulative_turnover)) {
    result.status = AggregateStatus::NumericOverflow;
    return result;
  }
  next.cumulative_turnover_numerator = accumulated;

  const auto start = timestamp - timestamp % period_ns_;
  if (start > std::numeric_limits<std::int64_t>::max() - period_ns_) {
    result.status = AggregateStatus::NumericOverflow;
    return result;
  }
  const auto end = start + period_ns_;
  if (!next.has_current || next.current_bar.start_ns != start) {
    if (next.has_current) {
      result.closed_bar = materialize(next);
      result.has_closed_bar = true;
    }
    next.current_bar = Bar{};
    next.current_bar.instrument_id = event.instrument_id;
    next.current_bar.start_ns = start;
    next.current_bar.end_ns = end;
    next.current_turnover_numerator = 0;
    next.has_current = true;
  }
  if (!add(next.current_turnover_numerator, trade_turnover, accumulated) ||
      !fits_int64(accumulated / next.turnover_denominator)) {
    result.status = AggregateStatus::NumericOverflow;
    return result;
  }
  next.current_turnover_numerator = accumulated;
  if (event.trade_quantity > std::numeric_limits<std::int64_t>::max() -
                                 next.current_bar.volume ||
      event.trade_quantity > std::numeric_limits<std::int64_t>::max() -
                                 next.cumulative_volume ||
      next.current_bar.trade_count == std::numeric_limits<std::uint64_t>::max()) {
    result.status = AggregateStatus::NumericOverflow;
    return result;
  }

  if (next.current_bar.trade_count == 0) {
    next.current_bar.open = event.trade_price;
    next.current_bar.high = event.trade_price;
    next.current_bar.low = event.trade_price;
  } else {
    next.current_bar.high = std::max(next.current_bar.high, event.trade_price);
    next.current_bar.low = std::min(next.current_bar.low, event.trade_price);
  }
  next.current_bar.close = event.trade_price;
  next.current_bar.volume += event.trade_quantity;
  next.cumulative_volume += event.trade_quantity;
  ++next.current_bar.trade_count;
  next.last_time_ns = timestamp;
  next.has_last_time = true;
  next.current_bar = materialize(next);

  if (state == nullptr) {
    state = acquire(event.instrument_id);
    if (state == nullptr) {
      result.status = AggregateStatus::CapacityExceeded;
      result.has_closed_bar = false;
      return result;
    }
  }
  *state = next;
  result.status = result.has_closed_bar ? AggregateStatus::BarClosed : AggregateStatus::Updated;
  return result;
}

bool TradeAggregator::flush(std::uint32_t instrument_id, Bar& bar) noexcept {
  auto* state = find(instrument_id);
  if (state == nullptr || !state->has_current) {
    return false;
  }
  bar = materialize(*state);
  state->has_current = false;
  state->current_bar = Bar{};
  state->current_turnover_numerator = 0;
  return true;
}

const Bar* TradeAggregator::current(std::uint32_t instrument_id) const noexcept {
  const auto* state = find(instrument_id);
  return state == nullptr || !state->has_current ? nullptr : &state->current_bar;
}

bool TradeAggregator::cumulative(std::uint32_t instrument_id, Vwap& value) const noexcept {
  const auto* state = find(instrument_id);
  if (state == nullptr || state->cumulative_volume == 0) {
    value = Vwap{};
    return false;
  }
  const auto volume = static_cast<Uint128>(state->cumulative_volume);
  const auto vwap = state->vwap_numerator / volume;
  const auto turnover = state->cumulative_turnover_numerator / state->turnover_denominator;
  value.valid = true;
  value.price = static_cast<std::int64_t>(vwap);
  value.remainder = static_cast<std::uint64_t>(state->vwap_numerator % volume);
  value.volume = state->cumulative_volume;
  value.turnover = static_cast<std::int64_t>(turnover);
  value.turnover_remainder = static_cast<std::uint64_t>(
      state->cumulative_turnover_numerator % state->turnover_denominator);
  value.turnover_denominator = state->turnover_denominator;
  return true;
}

}  // namespace md::preprocess
