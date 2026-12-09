#include "market/preprocess/preprocess.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using md::EventKind;
using md::MarketEvent;
using md::OrderAction;
using md::Side;
using md::UpdateAction;
using md::kMaxDepth;
using md::kUnavailableSequence;
namespace pp = md::preprocess;

#define CHECK_TRUE(expression)                                                   \
  do {                                                                           \
    if (!(expression)) {                                                         \
      throw std::runtime_error(std::string(__FILE__) + ":" +                   \
                               std::to_string(__LINE__) +                        \
                               ": check failed: " #expression);                  \
    }                                                                            \
  } while (false)

#define CHECK_THROWS(expression)                                                 \
  do {                                                                           \
    bool caught = false;                                                         \
    try {                                                                        \
      static_cast<void>(expression);                                             \
    } catch (const std::invalid_argument&) {                                     \
      caught = true;                                                             \
    }                                                                            \
    CHECK_TRUE(caught);                                                          \
  } while (false)

MarketEvent event(EventKind kind, std::uint16_t source = 1,
                  std::uint32_t instrument = 1, std::int64_t sequence = 1) {
  MarketEvent value{};
  value.kind = kind;
  value.continuity = md::Continuity::Strict;
  value.source_id = source;
  value.instrument_id = instrument;
  value.source_sequence = sequence;
  value.session_id = 7;
  value.exchange_time_ns = 1000;
  value.receive_time_ns = 1000;
  value.last_price = 100;
  if (kind == EventKind::Trade) {
    value.order_action = OrderAction::Execute;
    value.trade_price = 100;
    value.trade_quantity = 10;
  } else if (kind == EventKind::Order) {
    value.order_action = OrderAction::Add;
    value.side = Side::Buy;
    value.order_price = 100;
    value.order_quantity = 10;
    value.order_reference = 1;
  } else if (kind == EventKind::OrderBookDelta) {
    value.side = Side::Buy;
    value.order_price = 100;
    value.order_quantity = 10;
    value.update_action = UpdateAction::New;
  }
  return value;
}

MarketEvent order(std::uint64_t reference, Side side, std::int64_t price,
                  std::int64_t quantity, std::uint32_t instrument = 1,
                  std::uint16_t source = 1) {
  auto value = event(EventKind::Order, source, instrument);
  value.order_reference = reference;
  value.side = side;
  value.order_price = price;
  value.order_quantity = quantity;
  return value;
}

MarketEvent delta(Side side, std::int64_t price, std::int64_t quantity,
                  UpdateAction action = UpdateAction::Change) {
  auto value = event(EventKind::OrderBookDelta);
  value.side = side;
  value.order_price = price;
  value.order_quantity = quantity;
  value.update_action = action;
  return value;
}

MarketEvent trade(std::int64_t price, std::int64_t quantity, std::int64_t time,
                  std::uint32_t instrument = 1, std::uint16_t source = 1) {
  auto value = event(EventKind::Trade, source, instrument);
  value.last_price = price;
  value.trade_price = price;
  value.trade_quantity = quantity;
  value.price_scale = 1;
  value.quantity_scale = 1;
  value.amount_scale = 1;
  value.exchange_time_ns = time;
  value.receive_time_ns = time;
  return value;
}

void test_validation_and_normalization() {
  pp::EventNormalizer normalizer;
  auto input = event(EventKind::Trade);
  input.flags = 0x55;
  input.record_index = 123;
  input.preprocess_time_ns = kUnavailableSequence;
  MarketEvent output{};
  auto normalized = normalizer.normalize(input, 456789, output);
  CHECK_TRUE(normalized.accepted);
  CHECK_TRUE(output.preprocess_time_ns == 456789);
  auto expected = input;
  expected.preprocess_time_ns = 456789;
  CHECK_TRUE(std::memcmp(&expected, &output, sizeof(MarketEvent)) == 0);
  CHECK_TRUE(input.preprocess_time_ns == kUnavailableSequence);

  MarketEvent untouched = event(EventKind::Quote);
  untouched.local_sequence = 999;
  output = untouched;
  normalized = normalizer.normalize(input, -1, output);
  CHECK_TRUE(!normalized.accepted);
  CHECK_TRUE(normalized.error_code ==
             static_cast<std::uint32_t>(pp::ValidationError::InvalidTime));
  CHECK_TRUE(output.local_sequence == untouched.local_sequence);

  auto invalid = event(EventKind::Trade);
  invalid.price_scale = 0;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidScale));
  invalid = event(EventKind::Trade);
  invalid.trade_price = 0;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidPrice));
  invalid.trade_quantity = 0;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidQuantity));
  invalid = event(EventKind::Trade);
  invalid.total_volume = -1;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidQuantity));
  invalid.high_price = -1;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidPrice));
  invalid = event(EventKind::Trade);
  invalid.exchange_time_ns = -2;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidTime));
  invalid = event(EventKind::Trade);
  invalid.exchange_time_ns = 2000;
  invalid.receive_time_ns = 1000;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidTime));
  pp::EventNormalizer unordered_time({false, true});
  CHECK_TRUE(unordered_time.validate(invalid).accepted());

  invalid = event(EventKind::Trade);
  invalid.source_sequence = kUnavailableSequence;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidSequence));
  invalid.continuity = md::Continuity::HeartbeatOnly;
  CHECK_TRUE(normalizer.validate(invalid).accepted());
  invalid.instrument_id = 0;
  CHECK_TRUE(normalizer.validate(invalid).has(pp::ValidationError::InvalidInstrument));

  auto quote = event(EventKind::Quote);
  quote.depth = static_cast<std::uint8_t>(kMaxDepth + 1);
  CHECK_TRUE(normalizer.validate(quote).has(pp::ValidationError::InvalidDepth));
  quote = event(EventKind::Quote);
  quote.depth = 2;
  quote.bid_prices = {100, 101};
  quote.ask_prices = {103, 104};
  quote.bid_quantities = {1, 1};
  quote.ask_quantities = {1, 1};
  CHECK_TRUE(normalizer.validate(quote).has(pp::ValidationError::InvalidDepth));
  quote.bid_prices = {100, 99};
  quote.ask_prices = {101, 102};
  CHECK_TRUE(normalizer.validate(quote).has(pp::ValidationError::CrossedBook) == false);
  quote.ask_prices[0] = 100;
  CHECK_TRUE(normalizer.validate(quote).has(pp::ValidationError::CrossedBook));
  pp::EventNormalizer allow_crossed({true, false});
  CHECK_TRUE(allow_crossed.validate(quote).accepted());
  quote = event(EventKind::Quote);
  quote.depth = 1;
  quote.bid_prices[0] = 99;
  quote.bid_quantities[0] = 0;
  CHECK_TRUE(normalizer.validate(quote).has(pp::ValidationError::InvalidQuantity));

  auto add = event(EventKind::Order);
  add.order_price = 0;
  CHECK_TRUE(normalizer.validate(add).has(pp::ValidationError::InvalidPrice));
  auto executed = event(EventKind::Order);
  executed.order_action = OrderAction::Execute;
  executed.order_quantity = 0;
  CHECK_TRUE(normalizer.validate(executed).has(pp::ValidationError::InvalidQuantity));
  executed.order_action = OrderAction::Delete;
  CHECK_TRUE(normalizer.validate(executed).accepted());
  add = event(EventKind::OrderBookDelta);
  add.side = Side::Unknown;
  CHECK_TRUE(normalizer.validate(add).has(pp::ValidationError::InvalidSide));

  auto zero_time = event(EventKind::Trade);
  zero_time.exchange_time_ns = 0;
  zero_time.receive_time_ns = 0;
  CHECK_TRUE(normalizer.validate(zero_time).accepted());
}

void test_sequence_reorder_and_recovery() {
  pp::SequenceReorder reorder(2, 4);
  std::array<MarketEvent, 8> ready{};
  auto first = event(EventKind::Quote, 1, 1, 10);
  auto report = reorder.push(first, ready);
  CHECK_TRUE(report.status == pp::SequenceStatus::Emitted && report.ready_count == 1);
  CHECK_TRUE(ready[0].source_sequence == 10);

  auto buffered = event(EventKind::Quote, 1, 1, 12);
  buffered.preprocess_time_ns = 1200;
  report = reorder.push(buffered, ready);
  CHECK_TRUE(report.status == pp::SequenceStatus::Buffered && report.ready_count == 0);
  CHECK_TRUE(report.gap.present && report.gap.first_sequence == 11 &&
             report.gap.last_sequence == 11);
  CHECK_TRUE(report.arq.present && report.arq.reason == pp::ArqReason::GapDetected);
  auto later = event(EventKind::Quote, 1, 1, 13);
  later.preprocess_time_ns = 1300;
  report = reorder.push(later, ready);
  CHECK_TRUE(report.status == pp::SequenceStatus::Buffered);
  CHECK_TRUE(report.gap.first_sequence == 11 && report.gap.last_sequence == 11);
  CHECK_TRUE(reorder.buffered(1) == 2);
  report = reorder.push(buffered, ready);
  CHECK_TRUE(report.status == pp::SequenceStatus::Duplicate);
  CHECK_TRUE(reorder.buffered(1) == 2);

  auto missing = event(EventKind::Quote, 1, 1, 11);
  missing.preprocess_time_ns = 1100;
  report = reorder.push(missing, std::span<MarketEvent>(ready.data(), 2));
  CHECK_TRUE(report.status == pp::SequenceStatus::OutputFull);
  CHECK_TRUE(reorder.buffered(1) == 2 && report.expected_sequence == 11);
  report = reorder.push(missing, ready);
  CHECK_TRUE(report.status == pp::SequenceStatus::Emitted && report.ready_count == 3);
  CHECK_TRUE(ready[0].source_sequence == 11 && ready[1].source_sequence == 12 &&
             ready[2].source_sequence == 13);
  CHECK_TRUE(ready[0].preprocess_time_ns == 1100 &&
             ready[1].preprocess_time_ns == 1200 &&
             ready[2].preprocess_time_ns == 1300);
  CHECK_TRUE(reorder.buffered(1) == 0);

  auto too_far = event(EventKind::Quote, 1, 1, 18);
  report = reorder.push(too_far, ready);
  CHECK_TRUE(report.status == pp::SequenceStatus::WindowOverflow);
  CHECK_TRUE(report.arq.present && report.arq.reason == pp::ArqReason::WindowOverflow);
  CHECK_TRUE(report.gap.first_sequence == 14 && report.gap.last_sequence == 17);
  auto sixteen = event(EventKind::Quote, 1, 1, 16);
  report = reorder.push(sixteen, ready);
  CHECK_TRUE(report.status == pp::SequenceStatus::Buffered);
  CHECK_TRUE(report.gap.first_sequence == 14 && report.gap.last_sequence == 15);
  report = reorder.push(event(EventKind::Quote, 1, 1, 14), ready);
  CHECK_TRUE(report.ready_count == 1 && report.gap.present &&
             report.gap.first_sequence == 15 && report.gap.last_sequence == 15);
  report = reorder.push(event(EventKind::Quote, 1, 1, 15), ready);
  CHECK_TRUE(report.ready_count == 2 && ready[0].source_sequence == 15 &&
             ready[1].source_sequence == 16);
  CHECK_TRUE(!report.gap.present);

  auto other = event(EventKind::Quote, 2, 1, 1);
  CHECK_TRUE(reorder.push(other, ready).status == pp::SequenceStatus::Emitted);
  CHECK_TRUE(reorder.push(event(EventKind::Quote, 3, 1, 1), ready).status ==
             pp::SequenceStatus::SourceCapacity);
  auto unavailable = event(EventKind::Quote, 1, 1, kUnavailableSequence);
  CHECK_TRUE(reorder.push(unavailable, ready).status == pp::SequenceStatus::MissingSequence);

  CHECK_TRUE(reorder.push(event(EventKind::Quote, 1, 1, 18), ready).status ==
             pp::SequenceStatus::Buffered);
  auto new_session = event(EventKind::Quote, 1, 1, 5);
  new_session.session_id = 8;
  report = reorder.push(new_session, ready);
  CHECK_TRUE(report.status == pp::SequenceStatus::SessionReset && report.ready_count == 1);
  CHECK_TRUE(reorder.buffered(1) == 0 && ready[0].source_sequence == 5);

  pp::SequenceReorder single(1, 1);
  CHECK_TRUE(single.push(event(EventKind::Quote, 1, 1, 1), ready).ready_count == 1);
  CHECK_TRUE(single.push(event(EventKind::Quote, 1, 1, 2), ready).ready_count == 1);
  CHECK_TRUE(single.push(event(EventKind::Quote, 1, 1, 4), ready).status ==
             pp::SequenceStatus::WindowOverflow);
  reorder.reset(2);
  CHECK_TRUE(reorder.source_count() == 1);
  auto maximum = event(EventKind::Quote, 2, 1,
                       std::numeric_limits<std::int64_t>::max());
  CHECK_TRUE(reorder.push(maximum, ready).status == pp::SequenceStatus::Emitted);
  CHECK_TRUE(reorder.push(maximum, ready).status == pp::SequenceStatus::Duplicate);
  CHECK_THROWS(pp::SequenceReorder(0, 1));
  CHECK_THROWS(pp::SequenceReorder(1, 0));
}

void test_divergence_and_preprocessor() {
  pp::DivergenceDetector detector(2, 2, pp::DivergenceConfig{5, true});
  auto quote1 = event(EventKind::Quote, 1, 1, 1);
  quote1.exchange_time_ns = 100;
  quote1.receive_time_ns = 100;
  quote1.depth = 1;
  quote1.bid_prices[0] = 99;
  quote1.bid_quantities[0] = 1;
  quote1.ask_prices[0] = 101;
  quote1.ask_quantities[0] = 1;
  auto quote2 = quote1;
  quote2.source_id = 2;
  quote2.source_sequence = 50;
  quote2.exchange_time_ns = 104;
  quote2.receive_time_ns = 104;
  CHECK_TRUE(!detector.inspect(quote1).divergent());
  CHECK_TRUE(!detector.inspect(quote2).divergent());
  quote1.exchange_time_ns = 110;
  quote1.receive_time_ns = 110;
  quote1.last_price = 102;
  auto divergence = detector.inspect(quote1);
  CHECK_TRUE(divergence.divergent());
  CHECK_TRUE(divergence.reference_source == 2);
  CHECK_TRUE((static_cast<std::uint32_t>(divergence.fields) &
              static_cast<std::uint32_t>(pp::DivergenceField::ExchangeTime)) != 0);
  CHECK_TRUE((static_cast<std::uint32_t>(divergence.fields) &
              static_cast<std::uint32_t>(pp::DivergenceField::LastPrice)) != 0);

  auto trade2 = event(EventKind::Trade, 2, 1, 51);
  CHECK_TRUE(!detector.inspect(trade2).divergent());
  auto trade1 = trade2;
  trade1.source_id = 1;
  trade1.trade_quantity = 11;
  divergence = detector.inspect(trade1);
  CHECK_TRUE(divergence.divergent());
  CHECK_TRUE((static_cast<std::uint32_t>(divergence.fields) &
              static_cast<std::uint32_t>(pp::DivergenceField::TradeQuantity)) != 0);

  pp::DivergenceDetector limited(1, 1);
  CHECK_TRUE(!limited.inspect(event(EventKind::Quote, 1, 1, 1)).divergent());
  CHECK_TRUE(limited.inspect(event(EventKind::Quote, 2, 1, 1)).status ==
             pp::DivergenceStatus::CapacityExceeded);
  CHECK_TRUE(limited.inspect(event(EventKind::Quote, 1, 2, 1)).status ==
             pp::DivergenceStatus::CapacityExceeded);
  limited.reset();
  CHECK_TRUE(limited.instrument_count() == 0);

  pp::PreprocessorConfig config;
  config.source_capacity = 2;
  config.reorder_window = 4;
  config.instrument_capacity = 2;
  pp::Preprocessor preprocessor(config);
  std::array<MarketEvent, 8> output{};
  auto result = preprocessor.process(event(EventKind::Trade, 1, 1, 1), 111, output);
  CHECK_TRUE(result.status == pp::ProcessStatus::Emitted && result.emitted == 1);
  CHECK_TRUE(output[0].preprocess_time_ns == 111);
  result = preprocessor.process(event(EventKind::Trade, 1, 1, 3), 333, output);
  CHECK_TRUE(result.status == pp::ProcessStatus::Buffered && result.emitted == 0);
  CHECK_TRUE(preprocessor.buffered(1) == 1);
  result = preprocessor.process(event(EventKind::Trade, 1, 1, 3), 334, output);
  CHECK_TRUE(result.status == pp::ProcessStatus::Duplicate);
  result = preprocessor.process(event(EventKind::Trade, 1, 1, 2), 222, output);
  CHECK_TRUE(result.status == pp::ProcessStatus::Emitted && result.emitted == 2);
  CHECK_TRUE(output[0].source_sequence == 2 && output[0].preprocess_time_ns == 222);
  CHECK_TRUE(output[1].source_sequence == 3 && output[1].preprocess_time_ns == 333);

  auto heartbeat_quote = event(EventKind::Quote, 2, 2, kUnavailableSequence);
  heartbeat_quote.continuity = md::Continuity::HeartbeatOnly;
  result = preprocessor.process(heartbeat_quote, 444, output);
  CHECK_TRUE(result.status == pp::ProcessStatus::Emitted && result.emitted == 1);
  CHECK_TRUE(result.sequence.status == pp::SequenceStatus::NotSequenced);
  CHECK_TRUE(output[0].preprocess_time_ns == 444);
  result = preprocessor.process(heartbeat_quote, 445, {});
  CHECK_TRUE(result.status == pp::ProcessStatus::OutputFull);
  auto strict_missing = event(EventKind::Trade, 1, 1, kUnavailableSequence);
  CHECK_TRUE(preprocessor.process(strict_missing, 500, output).status ==
             pp::ProcessStatus::Rejected);
  auto bad = event(EventKind::Trade, 1, 1, 4);
  bad.trade_quantity = -1;
  result = preprocessor.process(bad, 500, output);
  CHECK_TRUE(result.status == pp::ProcessStatus::Rejected && result.emitted == 0);
  CHECK_TRUE(result.validation.has(pp::ValidationError::InvalidQuantity));

  auto second_source = event(EventKind::Trade, 2, 1, 1);
  second_source.trade_price = 101;
  result = preprocessor.process(second_source, 600, output);
  CHECK_TRUE(result.emitted == 1 && result.divergences == 1);
  CHECK_TRUE(result.divergence.divergent());
}

void test_order_lifecycle() {
  const pp::BookConfig config{3, 5, 5};
  pp::OrderBook book(1, 1, config);
  CHECK_TRUE(book.apply(order(1, Side::Buy, 100, 10)));
  CHECK_TRUE(book.apply(order(2, Side::Buy, 101, 5)));
  CHECK_TRUE(book.apply(order(3, Side::Buy, 99, 7)));
  CHECK_TRUE(book.apply(order(4, Side::Sell, 103, 8)));
  const auto* snapshot = &book.snapshot();
  CHECK_TRUE(snapshot->bid_depth == 3 && snapshot->ask_depth == 1);
  CHECK_TRUE(snapshot->bids[0].price == 101 && snapshot->bids[0].quantity == 5);
  CHECK_TRUE(snapshot->bids[1].price == 100 && snapshot->bids[2].price == 99);
  CHECK_TRUE(snapshot->asks[0].price == 103 && snapshot->order_count == 4);
  CHECK_TRUE(!snapshot->crossed);
  CHECK_TRUE(book.apply(order(1, Side::Buy, 100, 10)).error ==
             pp::BookError::DuplicateOrder);

  auto execute = order(2, Side::Unknown, 0, 2);
  execute.order_action = OrderAction::Execute;
  execute.order_quantity = 2;
  CHECK_TRUE(book.apply(execute));
  CHECK_TRUE(book.snapshot().bids[0].price == 101 && book.snapshot().bids[0].quantity == 3);

  auto matched = trade(102, 4, 1000);
  matched.bid_order_reference = 1;
  matched.ask_order_reference = 4;
  CHECK_TRUE(book.apply(matched));
  snapshot = &book.snapshot();
  CHECK_TRUE(snapshot->bids[1].price == 100 && snapshot->bids[1].quantity == 6);
  CHECK_TRUE(snapshot->asks[0].quantity == 4 && snapshot->last_trade_price == 102);
  auto invalid_match = matched;
  invalid_match.trade_quantity = 7;
  const auto before_invalid = *snapshot;
  CHECK_TRUE(book.apply(invalid_match).error == pp::BookError::InvalidQuantity);
  CHECK_TRUE(book.snapshot().bids[1].quantity == before_invalid.bids[1].quantity &&
             book.snapshot().asks[0].quantity == before_invalid.asks[0].quantity);

  auto cancel = order(2, Side::Unknown, 0, 3);
  cancel.order_action = OrderAction::Cancel;
  CHECK_TRUE(book.apply(cancel));
  CHECK_TRUE(book.snapshot().order_count == 3 && book.snapshot().bids[0].price == 100);
  CHECK_TRUE(book.apply(order(5, Side::Buy, 102, 2)));
  CHECK_TRUE(book.apply(order(6, Side::Buy, 104, 1)));
  snapshot = &book.snapshot();
  CHECK_TRUE(snapshot->bids[0].price == 104 && snapshot->bids[1].price == 102 &&
             snapshot->bids[2].price == 100);
  auto remove = order(6, Side::Unknown, 0, 0);
  remove.order_action = OrderAction::Delete;
  CHECK_TRUE(book.apply(remove));
  CHECK_TRUE(book.snapshot().bids[0].price == 102 && book.snapshot().bids[2].price == 99);

  auto replace = order(5, Side::Unknown, 105, 4);
  replace.order_action = OrderAction::Replace;
  replace.new_order_reference = 20;
  CHECK_TRUE(book.apply(replace));
  CHECK_TRUE(book.snapshot().bids[0].price == 105 && book.snapshot().bids[0].quantity == 4);
  replace.order_reference = 5;
  CHECK_TRUE(book.apply(replace).error == pp::BookError::UnknownOrder);
  auto unknown = order(999, Side::Unknown, 0, 1);
  unknown.order_action = OrderAction::Execute;
  CHECK_TRUE(book.apply(unknown).error == pp::BookError::UnknownOrder);

  auto unreferenced_trade = trade(106, 1, 1001);
  CHECK_TRUE(book.apply(unreferenced_trade));
  CHECK_TRUE(book.snapshot().last_trade_price == 106);
  auto quote = event(EventKind::Quote);
  quote.depth = 1;
  quote.bid_prices[0] = 105;
  quote.bid_quantities[0] = 5;
  quote.ask_prices[0] = 106;
  quote.ask_quantities[0] = 6;
  CHECK_TRUE(book.apply(quote));
  CHECK_TRUE(book.snapshot().bid_depth == 1);
  CHECK_TRUE(book.snapshot().ask_depth == 1);
  CHECK_TRUE(book.snapshot().bids[0].price == 105);
  CHECK_TRUE(book.snapshot().bids[0].quantity == 5);
  CHECK_TRUE(book.snapshot().asks[0].price == 106);
  CHECK_TRUE(book.snapshot().asks[0].quantity == 6);

  pp::OrderBook one_level(1, 1, pp::BookConfig{2, 2, 1});
  CHECK_TRUE(one_level.apply(order(1, Side::Buy, 100, 1)));
  CHECK_TRUE(one_level.apply(order(2, Side::Buy, 99, 1)).error ==
             pp::BookError::CapacityExceeded);
  pp::OrderBook one_order(1, 1, pp::BookConfig{2, 1, 2});
  CHECK_TRUE(one_order.apply(order(1, Side::Buy, 100, 1)));
  CHECK_TRUE(one_order.apply(order(2, Side::Buy, 99, 1)).error ==
             pp::BookError::CapacityExceeded);
  pp::OrderBook overflow(1, 1, pp::BookConfig{2, 2, 2});
  CHECK_TRUE(overflow.apply(
      order(1, Side::Buy, 100, std::numeric_limits<std::int64_t>::max())));
  CHECK_TRUE(overflow.apply(order(2, Side::Buy, 100, 1)).error ==
             pp::BookError::NumericOverflow);
  CHECK_TRUE(overflow.snapshot().bids[0].quantity ==
             std::numeric_limits<std::int64_t>::max());

  pp::BookManager manager(1, config);
  auto manager_quote = event(EventKind::Quote);
  manager_quote.depth = 1;
  manager_quote.bid_prices[0] = 100;
  manager_quote.bid_quantities[0] = 2;
  manager_quote.ask_prices[0] = 101;
  manager_quote.ask_quantities[0] = 3;
  CHECK_TRUE(manager.apply(manager_quote));
  CHECK_TRUE(manager.size() == 1);
  CHECK_TRUE(manager.find(1, 1) != nullptr);
  CHECK_TRUE(manager.apply(order(1, Side::Buy, 100, 1)));
  CHECK_TRUE(manager.find(1, 1) != nullptr && manager.size() == 1);
  CHECK_TRUE(manager.apply(order(2, Side::Buy, 100, 1, 2, 2)).error ==
             pp::BookError::CapacityExceeded);
  CHECK_THROWS(pp::OrderBook(pp::BookConfig{kMaxDepth + 1, 1, 1}));
  CHECK_THROWS(pp::BookManager(0, config));
}

void test_book_deltas() {
  pp::OrderBook book(1, 1, pp::BookConfig{2, 1, 2});
  CHECK_TRUE(book.apply(delta(Side::Buy, 100, 5, UpdateAction::New)));
  CHECK_TRUE(book.apply(delta(Side::Buy, 101, 7)));
  CHECK_TRUE(book.apply(delta(Side::Sell, 105, 4, UpdateAction::New)));
  CHECK_TRUE(book.apply(delta(Side::Sell, 103, 6)));
  CHECK_TRUE(book.snapshot().bids[0].price == 101 && book.snapshot().bids[1].price == 100);
  CHECK_TRUE(book.snapshot().asks[0].price == 103 && book.snapshot().asks[1].price == 105);
  CHECK_TRUE(book.apply(delta(Side::Buy, 100, 8)));
  CHECK_TRUE(book.snapshot().bids[1].quantity == 8);
  CHECK_TRUE(book.apply(delta(Side::Buy, 101, 2, UpdateAction::Delete)));
  CHECK_TRUE(book.snapshot().bids[0].quantity == 5);
  CHECK_TRUE(book.apply(delta(Side::Sell, 103, 0, UpdateAction::Delete)));
  CHECK_TRUE(book.snapshot().ask_depth == 1 && book.snapshot().asks[0].price == 105);
  const auto updates = book.snapshot().update_count;
  auto unknown_delete = book.apply(delta(Side::Sell, 99, 0, UpdateAction::Delete));
  CHECK_TRUE(unknown_delete && !unknown_delete.changed);
  CHECK_TRUE(book.snapshot().update_count == updates + 1);
  CHECK_TRUE(book.apply(delta(Side::Buy, 101, 0)));
  CHECK_TRUE(book.apply(delta(Side::Buy, 99, 1, UpdateAction::New)));
  CHECK_TRUE(book.apply(delta(Side::Buy, 98, 1, UpdateAction::New)).error ==
             pp::BookError::CapacityExceeded);
  CHECK_TRUE(book.apply(delta(Side::Unknown, 100, 1)).error == pp::BookError::InvalidSide);
  CHECK_TRUE(book.apply(delta(Side::Buy, 0, 1)).error == pp::BookError::InvalidPrice);
  CHECK_TRUE(book.apply(delta(Side::Buy, 100, -1)).error == pp::BookError::InvalidQuantity);
  CHECK_TRUE(book.apply(delta(Side::Buy, 100, 20, UpdateAction::Delete)).error ==
             pp::BookError::InvalidQuantity);
  auto invalid_action = delta(Side::Buy, 100, 1);
  invalid_action.update_action = static_cast<UpdateAction>(99);
  CHECK_TRUE(book.apply(invalid_action).error == pp::BookError::InvalidAction);
  CHECK_TRUE(book.apply(delta(Side::Buy, 99, 0, UpdateAction::Delete)));
  CHECK_TRUE(book.apply(delta(Side::Buy, 106, 1)));
  CHECK_TRUE(book.snapshot().crossed);
}

void test_trade_aggregation() {
  pp::TradeAggregator aggregator(2, 100);
  auto result = aggregator.apply(trade(101, 3, 5));
  CHECK_TRUE(result.status == pp::AggregateStatus::Updated && !result.has_closed_bar);
  result = aggregator.apply(trade(102, 2, 50));
  CHECK_TRUE(result.status == pp::AggregateStatus::Updated);
  const auto* current = aggregator.current(1);
  CHECK_TRUE(current != nullptr && current->start_ns == 0 && current->end_ns == 100);
  CHECK_TRUE(current->open == 101 && current->high == 102 && current->low == 101 &&
             current->close == 102);
  CHECK_TRUE(current->volume == 5);
  CHECK_TRUE(current->turnover == 507);
  CHECK_TRUE(current->trade_count == 2);
  pp::Vwap vwap;
  CHECK_TRUE(aggregator.cumulative(1, vwap));
  CHECK_TRUE(vwap.valid && vwap.price == 101 && vwap.remainder == 2 && vwap.volume == 5);
  CHECK_TRUE(vwap.turnover == 507 && vwap.turnover_remainder == 0);

  result = aggregator.apply(trade(103, 4, 100));
  CHECK_TRUE(result.status == pp::AggregateStatus::BarClosed && result.has_closed_bar);
  CHECK_TRUE(result.closed_bar.close == 102 && result.closed_bar.volume == 5 &&
             result.closed_bar.turnover == 507);
  current = aggregator.current(1);
  CHECK_TRUE(current->start_ns == 100 && current->end_ns == 200 && current->open == 103 &&
             current->volume == 4 && current->turnover == 412);
  CHECK_TRUE(aggregator.cumulative(1, vwap));
  CHECK_TRUE(vwap.price == 102 && vwap.remainder == 1 && vwap.volume == 9 &&
             vwap.turnover == 919);

  result = aggregator.apply(trade(100, 1, 250));
  CHECK_TRUE(result.has_closed_bar && result.closed_bar.start_ns == 100 &&
             result.closed_bar.close == 103);
  current = aggregator.current(1);
  CHECK_TRUE(current->start_ns == 200 && current->open == 100 && current->turnover == 100);
  CHECK_TRUE(aggregator.cumulative(1, vwap));
  CHECK_TRUE(vwap.price == 101 && vwap.remainder == 9 && vwap.volume == 10 &&
             vwap.turnover == 1019);

  pp::Bar flushed;
  CHECK_TRUE(aggregator.flush(1, flushed));
  CHECK_TRUE(flushed.start_ns == 200 && flushed.close == 100 && flushed.volume == 1);
  CHECK_TRUE(!aggregator.flush(1, flushed));
  CHECK_TRUE(aggregator.current(1) == nullptr);
  CHECK_TRUE(aggregator.cumulative(1, vwap) && vwap.volume == 10 && vwap.remainder == 9);
  CHECK_TRUE(aggregator.apply(trade(105, 2, 260)).updated());
  CHECK_TRUE(aggregator.cumulative(1, vwap));
  CHECK_TRUE(vwap.price == 102 && vwap.remainder == 5 && vwap.volume == 12);
  const auto volume_before = vwap.volume;
  CHECK_TRUE(aggregator.apply(trade(104, 1, 259)).status ==
             pp::AggregateStatus::OutOfOrderTrade);
  CHECK_TRUE(aggregator.cumulative(1, vwap) && vwap.volume == volume_before);
  auto changed_scale = trade(105, 1, 261);
  changed_scale.price_scale = 1000;
  CHECK_TRUE(aggregator.apply(changed_scale).status == pp::AggregateStatus::ScaleMismatch);
  CHECK_TRUE(aggregator.apply(event(EventKind::Quote)).status ==
             pp::AggregateStatus::InvalidTrade);
  auto cancel = trade(0, 0, 262);
  cancel.order_action = OrderAction::Cancel;
  CHECK_TRUE(aggregator.apply(cancel).status == pp::AggregateStatus::IgnoredCancel);
  CHECK_TRUE(aggregator.apply(trade(0, 1, 262)).status == pp::AggregateStatus::InvalidTrade);
  CHECK_TRUE(aggregator.apply(trade(1, 0, 262)).status == pp::AggregateStatus::InvalidTrade);
  CHECK_TRUE(aggregator.apply(trade(1, 1, -1)).status == pp::AggregateStatus::InvalidTrade);

  CHECK_TRUE(aggregator.apply(trade(100, 1, 1, 2)).updated());
  CHECK_TRUE(aggregator.apply(trade(100, 1, 1, 3)).status ==
             pp::AggregateStatus::CapacityExceeded);
  pp::Vwap unknown;
  CHECK_TRUE(!aggregator.cumulative(99, unknown) && !unknown.valid);

  pp::TradeAggregator fractional(1, 1000);
  auto scaled = trade(1001, 50, 1);
  scaled.price_scale = 1000;
  scaled.quantity_scale = 100;
  scaled.amount_scale = 100;
  CHECK_TRUE(fractional.apply(scaled).updated());
  current = fractional.current(1);
  CHECK_TRUE(current->turnover == 50 && current->turnover_remainder == 5000 &&
             current->turnover_denominator == 100000);
  CHECK_TRUE(fractional.cumulative(1, vwap));
  CHECK_TRUE(vwap.price == 1001 && vwap.remainder == 0 && vwap.turnover == 50 &&
             vwap.turnover_remainder == 5000);

  pp::TradeAggregator overflow(1, 100);
  auto huge = trade(std::numeric_limits<std::int64_t>::max(),
                    std::numeric_limits<std::int64_t>::max(), 1);
  huge.price_scale = 1;
  huge.quantity_scale = 1;
  huge.amount_scale = std::numeric_limits<std::uint32_t>::max();
  CHECK_TRUE(overflow.apply(huge).status == pp::AggregateStatus::NumericOverflow);
  CHECK_TRUE(overflow.size() == 0);
  CHECK_THROWS(pp::TradeAggregator(0, 100));
  CHECK_THROWS(pp::TradeAggregator(1, 0));
}

void test_trading_state() {
  pp::TradingStateTracker tracker(2, 2);
  const std::array<pp::SessionWindow, 2> sessions{
      pp::SessionWindow{100, 200}, pp::SessionWindow{300, 400}};
  CHECK_TRUE(tracker.configure(1, sessions, 110, 90));
  auto quote = event(EventKind::Quote);
  quote.last_price = 95;
  quote.exchange_time_ns = 100;
  quote.receive_time_ns = 100;
  auto state = tracker.evaluate(quote);
  CHECK_TRUE(state.accepted() && state.session_open() && state.tradable());
  CHECK_TRUE(state.phase == pp::TradingPhase::Trading);
  quote.exchange_time_ns = 99;
  CHECK_TRUE(!tracker.evaluate(quote).session_open());
  quote.exchange_time_ns = 200;
  CHECK_TRUE(tracker.evaluate(quote).phase == pp::TradingPhase::Closed);
  quote.exchange_time_ns = 299;
  CHECK_TRUE(!tracker.evaluate(quote).session_open());
  quote.exchange_time_ns = 300;
  CHECK_TRUE(tracker.evaluate(quote).session_open());

  quote.exchange_time_ns = 120;
  quote.last_price = 110;
  state = tracker.evaluate(quote);
  CHECK_TRUE(state.limit_state == pp::PriceLimitState::AtUpper);
  CHECK_TRUE(pp::has_flag(state.flags, pp::TradingFlag::AtUpperLimit));
  quote.last_price = 90;
  CHECK_TRUE(tracker.evaluate(quote).limit_state == pp::PriceLimitState::AtLower);
  quote.last_price = 111;
  state = tracker.evaluate(quote);
  CHECK_TRUE(state.limit_state == pp::PriceLimitState::BeyondUpper);
  CHECK_TRUE(pp::has_flag(state.flags, pp::TradingFlag::UpperLimitBreached));
  quote.last_price = 89;
  CHECK_TRUE(tracker.evaluate(quote).limit_state == pp::PriceLimitState::BeyondLower);

  CHECK_TRUE(tracker.set_halted(1, true));
  quote.last_price = 100;
  state = tracker.evaluate(quote);
  CHECK_TRUE(state.halted() && !state.tradable() && state.phase == pp::TradingPhase::Halted);
  auto instrument_state = event(EventKind::InstrumentState);
  instrument_state.exchange_time_ns = 120;
  instrument_state.receive_time_ns = 120;
  instrument_state.state_code = 'T';
  CHECK_TRUE(tracker.evaluate(instrument_state).tradable());
  instrument_state.state_code = 'H';
  CHECK_TRUE(tracker.evaluate(instrument_state).halted());
  instrument_state.state_code = 'R';
  instrument_state.upper_limit_price = 120;
  instrument_state.lower_limit_price = 80;
  state = tracker.evaluate(instrument_state);
  CHECK_TRUE(state.tradable() && state.upper_limit == 120 && state.lower_limit == 80);
  instrument_state.upper_limit_price = 70;
  CHECK_TRUE(tracker.evaluate(instrument_state).status == pp::TradingStateStatus::InvalidLimits);
  instrument_state.upper_limit_price = 0;
  instrument_state.lower_limit_price = 0;
  CHECK_TRUE(tracker.evaluate(instrument_state).upper_limit == 120);

  quote = event(EventKind::Quote);
  quote.exchange_time_ns = 120;
  quote.receive_time_ns = 120;
  quote.last_price = 0;
  quote.depth = 1;
  quote.bid_prices[0] = 120;
  quote.bid_quantities[0] = 1;
  CHECK_TRUE(tracker.evaluate(quote).limit_state == pp::PriceLimitState::AtUpper);
  auto unknown = event(EventKind::Quote, 1, 99);
  CHECK_TRUE(tracker.evaluate(unknown).status == pp::TradingStateStatus::UnknownInstrument);
  quote.exchange_time_ns = kUnavailableSequence;
  quote.receive_time_ns = kUnavailableSequence;
  CHECK_TRUE(tracker.evaluate(quote).status == pp::TradingStateStatus::InvalidTime);

  CHECK_TRUE(!tracker.configure(2, std::span<const pp::SessionWindow>(sessions.data(), 3)));
  CHECK_TRUE(!tracker.configure(2, sessions, 80, 90));
  const std::array<pp::SessionWindow, 1> invalid_session{pp::SessionWindow{10, 10}};
  CHECK_TRUE(!tracker.configure(2, invalid_session));
  CHECK_TRUE(tracker.configure(
      2, std::span<const pp::SessionWindow>(invalid_session).subspan(0, 0)));
  CHECK_TRUE(!tracker.configure(3, sessions));
  CHECK_TRUE(!tracker.set_limits(99, 1, 0));
  CHECK_TRUE(!tracker.set_halted(99, true));
  CHECK_THROWS(pp::TradingStateTracker(0, 1));
  CHECK_THROWS(pp::TradingStateTracker(1, 0));
}

void test_normalized_integration() {
  pp::PreprocessorConfig config;
  config.source_capacity = 1;
  config.reorder_window = 4;
  config.instrument_capacity = 1;
  pp::Preprocessor preprocessor(config);
  pp::BookManager books(1, pp::BookConfig{3, 4, 4});
  pp::TradeAggregator aggregator(1, 100);
  pp::TradingStateTracker states(1, 1);
  const std::array<pp::SessionWindow, 1> session{pp::SessionWindow{0, 1000}};
  CHECK_TRUE(states.configure(1, session, 1000, 1));
  std::array<MarketEvent, 4> output{};

  auto baseline = event(EventKind::Quote, 1, 1, 1);
  CHECK_TRUE(preprocessor.process(baseline, 9, output).emitted == 1);
  auto second = trade(102, 2, 110);
  second.source_sequence = 3;
  auto result = preprocessor.process(second, 10, output);
  CHECK_TRUE(result.status == pp::ProcessStatus::Buffered);
  auto first = trade(101, 1, 90);
  first.source_sequence = 2;
  result = preprocessor.process(first, 11, output);
  CHECK_TRUE(result.emitted == 2);
  std::size_t books_seen = 0;
  std::size_t bars_closed = 0;
  for (std::size_t i = 0; i < result.emitted; ++i) {
    CHECK_TRUE(output[i].preprocess_time_ns == 11 || output[i].preprocess_time_ns == 10);
    CHECK_TRUE(books.apply(output[i]));
    ++books_seen;
    if (aggregator.apply(output[i]).has_closed_bar) {
      ++bars_closed;
    }
    CHECK_TRUE(states.evaluate(output[i]).tradable());
  }
  CHECK_TRUE(books_seen == 2 && bars_closed == 1);
  CHECK_TRUE(books.find(1, 1)->last_trade_price == 102);
  pp::Vwap vwap;
  CHECK_TRUE(aggregator.cumulative(1, vwap));
  CHECK_TRUE(vwap.price == 101 && vwap.remainder == 2 && vwap.volume == 3);
}

}  // namespace

int main() {
  const std::array<std::pair<const char*, void (*)()>, 8> tests{{
      {"validation_and_normalization", test_validation_and_normalization},
      {"sequence_reorder_and_recovery", test_sequence_reorder_and_recovery},
      {"divergence_and_preprocessor", test_divergence_and_preprocessor},
      {"order_lifecycle", test_order_lifecycle},
      {"book_deltas", test_book_deltas},
      {"trade_aggregation", test_trade_aggregation},
      {"trading_state", test_trading_state},
      {"normalized_integration", test_normalized_integration},
  }};
  for (const auto& [name, test] : tests) {
    try {
      test();
      std::cout << "[PASS] " << name << '\n';
    } catch (const std::exception& error) {
      std::cerr << "[FAIL] " << name << ": " << error.what() << '\n';
      return 1;
    } catch (...) {
      std::cerr << "[FAIL] " << name << ": unknown exception\n";
      return 1;
    }
  }
  std::cout << tests.size() << " preprocess test groups passed\n";
  return 0;
}
