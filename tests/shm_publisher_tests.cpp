#include "market/distribution/shm_publisher.h"
#include "sim/event_source.h"

#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>

#define SHM_CHECK(expression) do { if (!(expression)) throw std::runtime_error(#expression); } while (false)

int main() {
  const std::string name = "project1-publisher-" + std::to_string(::getpid());
  sim::ShmJournalWriter::unlink(name);
  try {
    md::ShmJournalPublisher publisher(name, 8);
    SHM_CHECK(publisher.error().empty());
    md::MarketEvent quote;
    quote.kind = md::EventKind::Quote;
    quote.source_id = 7;
    quote.instrument_id = 42;
    quote.exchange_time_ns = 100;
    quote.source_sequence = 900;
    quote.record_index = 4;
    quote.depth = 1;
    quote.last_price = 1000;
    quote.bid_prices[0] = 999;
    quote.ask_prices[0] = 1001;
    quote.bid_quantities[0] = 10;
    quote.ask_quantities[0] = 20;
    SHM_CHECK(publisher.publish(quote));
    md::MarketEvent trade = quote;
    trade.kind = md::EventKind::Trade;
    trade.exchange_time_ns = 101;
    trade.source_sequence = 901;
    trade.trade_price = 1000;
    trade.trade_quantity = 3;
    SHM_CHECK(publisher.publish(trade));
    SHM_CHECK(publisher.committed_sequence() == 2);

    sim::ShmReplaySource first(name);
    sim::ShmReplaySource second(name);
    for (int index = 0; index < 2; ++index) {
      const auto left = first.next();
      const auto right = second.next();
      SHM_CHECK(left.ok() && right.ok() && left.event == right.event);
      SHM_CHECK(left.event.local_sequence == static_cast<std::uint64_t>(index + 1));
      const auto& market = std::get<sim::MarketData>(left.event.payload);
      SHM_CHECK(market.instrument_id == 42 && left.event.source_id == 7);
      if (index == 0) {
        SHM_CHECK(market.kind == sim::MarketData::Kind::Quote);
        SHM_CHECK(market.quote.ask_prices[0] == 1001 && market.quote.ask_quantities[0] == 20);
      } else {
        SHM_CHECK(market.kind == sim::MarketData::Kind::Trade);
        SHM_CHECK(market.trade.price == 1000 && market.trade.quantity == 3);
      }
    }
    SHM_CHECK(first.next().status == sim::SourceStatus::End);
    publisher.close();
    md::MarketEvent heartbeat = quote;
    heartbeat.kind = md::EventKind::Heartbeat;
    SHM_CHECK(!publisher.publish(heartbeat));
    SHM_CHECK(sim::ShmJournalWriter::unlink(name));
    std::cout << "shm_publisher_tests: PASS\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    sim::ShmJournalWriter::unlink(name);
    return 1;
  }
}
