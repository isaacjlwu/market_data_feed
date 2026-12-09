#include "market/ingest/wts_bridge.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <limits>

namespace md {
namespace {

std::int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

bool scaled(double value, std::uint32_t scale, std::int64_t& output) {
  if (!std::isfinite(value) || value < 0 || scale == 0 ||
      value > static_cast<double>(std::numeric_limits<std::int64_t>::max()) / scale) {
    return false;
  }
  output = static_cast<std::int64_t>(std::llround(value * scale));
  return true;
}

Side side_from_wts(wtp::WTSBSDirectType side) {
  if (side == BDT_Buy) return Side::Buy;
  if (side == BDT_Sell) return Side::Sell;
  return Side::Unknown;
}

}  // namespace

WtsProjector::WtsProjector(InstrumentRegistry& registry, Protocol protocol,
                           std::uint16_t source_id, int utc_offset_minutes)
    : registry_(registry), protocol_(protocol), source_id_(source_id),
      utc_offset_minutes_(utc_offset_minutes) {}

NormalizationResult WtsProjector::begin(const char* exchange, const char* symbol,
                                        EventKind kind, std::uint32_t action_date,
                                        std::uint32_t action_time, MarketEvent& event) const {
  event = MarketEvent{};
  if (exchange == nullptr || symbol == nullptr) return {false, 1};
  const auto* metadata = registry_.find(exchange, symbol);
  if (metadata == nullptr) return {false, 1};
  const auto timestamp = wts_time_to_epoch_ns(action_date, action_time, utc_offset_minutes_);
  if (timestamp == kUnavailableSequence) return {false, 2};
  event.protocol = protocol_;
  event.kind = kind;
  event.continuity = Continuity::HeartbeatOnly;
  event.source_id = source_id_;
  event.instrument_id = metadata->id;
  event.price_scale = metadata->price_scale;
  event.quantity_scale = metadata->quantity_scale;
  event.exchange_time_ns = timestamp;
  event.receive_time_ns = now_ns();
  return {};
}

NormalizationResult WtsProjector::project(wtp::WTSTickData& tick, MarketEvent& event) const {
  const auto& value = tick.getTickStruct();
  auto result = begin(tick.exchg(), tick.code(), EventKind::Quote, tick.actiondate(),
                      tick.actiontime(), event);
  if (!result.accepted) return result;
  const auto scale = event.price_scale;
  if (!scaled(value.price, scale, event.last_price) ||
      !scaled(value.open, scale, event.open_price) ||
      !scaled(value.high, scale, event.high_price) ||
      !scaled(value.low, scale, event.low_price) ||
      !scaled(value.pre_close, scale, event.pre_close_price) ||
      !scaled(value.upper_limit, scale, event.upper_limit_price) ||
      !scaled(value.lower_limit, scale, event.lower_limit_price) ||
      !scaled(value.total_volume, event.quantity_scale, event.total_volume) ||
      !scaled(value.total_turnover, event.amount_scale, event.total_turnover) ||
      !scaled(value.open_interest, event.quantity_scale, event.open_interest)) {
    return {false, 3};
  }
  for (std::size_t i = 0; i < kMaxDepth; ++i) {
    if (!scaled(value.bid_prices[i], scale, event.bid_prices[i]) ||
        !scaled(value.ask_prices[i], scale, event.ask_prices[i]) ||
        !scaled(value.bid_qty[i], event.quantity_scale, event.bid_quantities[i]) ||
        !scaled(value.ask_qty[i], event.quantity_scale, event.ask_quantities[i])) {
      return {false, 4};
    }
    if (value.bid_prices[i] != 0 || value.ask_prices[i] != 0) {
      event.depth = static_cast<std::uint8_t>(i + 1);
    }
    if (i > 0 && ((event.bid_prices[i] > 0 && event.bid_prices[i - 1] > 0 &&
                   event.bid_prices[i] > event.bid_prices[i - 1]) ||
                  (event.ask_prices[i] > 0 && event.ask_prices[i - 1] > 0 &&
                   event.ask_prices[i] < event.ask_prices[i - 1]))) {
      return {false, 5};
    }
  }
  return {};
}

NormalizationResult WtsProjector::project(wtp::WTSOrdDtlData& order, MarketEvent& event) const {
  const auto& value = order.getOrdDtlStruct();
  auto result = begin(order.exchg(), order.code(), EventKind::Order, order.actiondate(),
                      order.actiontime(), event);
  if (!result.accepted) return result;
  if (!scaled(value.price, event.price_scale, event.order_price) ||
      !scaled(value.volume, event.quantity_scale, event.order_quantity)) return {false, 3};
  event.source_sequence = static_cast<std::int64_t>(value.index);
  event.order_reference = value.index;
  event.side = side_from_wts(value.side);
  event.order_action = value.otype == ODT_Unknown ? OrderAction::Unknown : OrderAction::Add;
  event.state_code = static_cast<char>(value.otype);
  return {};
}

NormalizationResult WtsProjector::project(wtp::WTSOrdQueData& queue, MarketEvent& event) const {
  const auto& value = queue.getOrdQueStruct();
  auto result = begin(queue.exchg(), queue.code(), EventKind::OrderBookDelta,
                      queue.actiondate(), queue.actiontime(), event);
  if (!result.accepted) return result;
  if (!scaled(value.price, event.price_scale, event.order_price) ||
      !scaled(value.qsize, event.quantity_scale, event.order_quantity) ||
      !scaled(value.order_items, 1, event.total_volume)) return {false, 3};
  event.side = side_from_wts(value.side);
  event.order_action = OrderAction::Replace;
  for (std::size_t i = 0; i < event.queue_volumes.size(); ++i) {
    event.queue_volumes[i] = static_cast<std::int64_t>(value.volumes[i]) * event.quantity_scale;
  }
  return {};
}

NormalizationResult WtsProjector::project(wtp::WTSTransData& trade, MarketEvent& event) const {
  const auto& value = trade.getTransStruct();
  auto result = begin(trade.exchg(), trade.code(), EventKind::Trade, trade.actiondate(),
                      trade.actiontime(), event);
  if (!result.accepted) return result;
  if (!scaled(value.price, event.price_scale, event.trade_price) ||
      !scaled(value.volume, event.quantity_scale, event.trade_quantity)) return {false, 3};
  event.source_sequence = value.index;
  event.side = side_from_wts(value.side);
  event.state_code = static_cast<char>(value.ttype);
  event.order_action = value.ttype == TT_Cancel ? OrderAction::Cancel : OrderAction::Execute;
  event.bid_order_reference = static_cast<std::uint64_t>(std::max<std::int64_t>(value.bidorder, 0));
  event.ask_order_reference = static_cast<std::uint64_t>(std::max<std::int64_t>(value.askorder, 0));
  return {};
}

WtsParserBridge::WtsParserBridge(WtsProjector projector, EventSink event_sink,
                                 SessionSink session_sink)
    : projector_(std::move(projector)), event_sink_(std::move(event_sink)),
      session_sink_(std::move(session_sink)) {}

void WtsParserBridge::handleEvent(wtp::WTSParserEvent event, std::int32_t error_code) {
  if (session_sink_) session_sink_(event, error_code);
}

template <typename T>
void WtsParserBridge::normalize_and_emit(T* value) {
  if (value == nullptr) {
    ++rejected_;
    return;
  }
  MarketEvent event{};
  if (!projector_.project(*value, event).accepted) {
    ++rejected_;
    return;
  }
  emit(event);
}

void WtsParserBridge::emit(const MarketEvent& event) {
  if (!event_sink_ || !event_sink_(event)) ++backpressure_failures_;
}
void WtsParserBridge::handleQuote(wtp::WTSTickData* quote, std::uint32_t) { normalize_and_emit(quote); }
void WtsParserBridge::handleOrderQueue(wtp::WTSOrdQueData* queue) { normalize_and_emit(queue); }
void WtsParserBridge::handleOrderDetail(wtp::WTSOrdDtlData* order) { normalize_and_emit(order); }
void WtsParserBridge::handleTransaction(wtp::WTSTransData* trade) { normalize_and_emit(trade); }
void WtsParserBridge::handleParserLog(wtp::WTSLogLevel, const char*) {}

}  // namespace md
