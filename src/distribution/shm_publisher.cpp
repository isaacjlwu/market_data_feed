#include "market/distribution/shm_publisher.h"

#include <algorithm>

namespace md {

ShmJournalPublisher::ShmJournalPublisher(const std::string& name, std::uint64_t slots)
    : writer_(name, slots), error_(writer_.error()) {}

bool ShmJournalPublisher::publish(const MarketEvent& event) {
  if (!error_.empty()) return false;
  if (event.kind != EventKind::Quote && event.kind != EventKind::Trade) {
    error_ = "project 3 SHM adapter accepts normalized Quote/Trade events only";
    return false;
  }
  sim::InputEvent output;
  output.event_time_ns = event.exchange_time_ns >= 0 ? event.exchange_time_ns : event.receive_time_ns;
  output.source_id = event.source_id;
  output.source_sequence = event.source_sequence;
  output.record_index = event.record_index;
  output.local_sequence = event.local_sequence;
  sim::MarketData market;
  market.instrument_id = event.instrument_id;
  if (event.kind == EventKind::Trade) {
    market.kind = sim::MarketData::Kind::Trade;
    market.trade.price = event.trade_price;
    market.trade.quantity = event.trade_quantity;
  } else {
    market.kind = sim::MarketData::Kind::Quote;
    market.quote.depth = static_cast<std::uint8_t>(std::min<std::size_t>(event.depth, sim::kMaxDepth));
    market.quote.last_price = event.last_price;
    for (std::size_t index = 0; index < sim::kMaxDepth; ++index) {
      market.quote.bid_prices[index] = event.bid_prices[index];
      market.quote.ask_prices[index] = event.ask_prices[index];
      market.quote.bid_quantities[index] = event.bid_quantities[index];
      market.quote.ask_quantities[index] = event.ask_quantities[index];
    }
  }
  output.payload = market;
  if (!writer_.publish(output)) {
    error_ = writer_.error();
    return false;
  }
  return true;
}

void ShmJournalPublisher::close() { writer_.close(); }
std::uint64_t ShmJournalPublisher::committed_sequence() const { return writer_.committed_sequence(); }

}  // namespace md
