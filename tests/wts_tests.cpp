#include "../apps/wt_live.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wpessimizing-move"
#pragma GCC diagnostic ignored "-Wreorder"
#pragma GCC diagnostic ignored "-Wunused-parameter"
#include "ParserCTP.h"
#include "ParserXTP.h"
#pragma GCC diagnostic pop

#include <algorithm>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

#define CHECK_TRUE(expression)                                                \
  do {                                                                        \
    if (!(expression)) {                                                      \
      throw std::runtime_error(std::string(__FILE__) + ":" +                 \
                               std::to_string(__LINE__) +                     \
                               ": check failed: " #expression);               \
    }                                                                         \
  } while (false)

class Recorder {
 public:
  void on_event(const md::MarketEvent& event) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      events_.push_back(event);
      callback_threads_.push_back(std::this_thread::get_id());
    }
    ready_.notify_all();
  }

  bool wait(std::size_t count, std::chrono::milliseconds timeout = std::chrono::seconds(2)) {
    std::unique_lock<std::mutex> lock(mutex_);
    return ready_.wait_for(lock, timeout, [this, count] { return events_.size() >= count; });
  }

  std::size_t size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return events_.size();
  }

  std::vector<md::MarketEvent> events() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return events_;
  }

  std::vector<std::thread::id> threads() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return callback_threads_;
  }

 private:
  mutable std::mutex mutex_;
  std::condition_variable ready_;
  std::vector<md::MarketEvent> events_;
  std::vector<std::thread::id> callback_threads_;
};

CThostFtdcDepthMarketDataField ctp_quote() {
  CThostFtdcDepthMarketDataField value{};
  std::strcpy(value.InstrumentID, "rb2501");
  std::strcpy(value.ExchangeID, "SHFE");
  std::strcpy(value.ActionDay, "20240102");
  std::strcpy(value.UpdateTime, "09:30:01");
  value.UpdateMillisec = 234;
  value.LastPrice = 100.123;
  value.OpenPrice = 99.9;
  value.HighestPrice = 101.1;
  value.LowestPrice = 99.8;
  value.PreClosePrice = 99.7;
  value.PreSettlementPrice = 99.6;
  value.SettlementPrice = std::numeric_limits<double>::max();
  value.UpperLimitPrice = 110.0;
  value.LowerLimitPrice = 90.0;
  value.Volume = 1234;
  value.Turnover = 9876543.21;
  value.OpenInterest = 456;
  value.PreOpenInterest = 450;

  double* bids[] = {&value.BidPrice1, &value.BidPrice2, &value.BidPrice3,
                    &value.BidPrice4, &value.BidPrice5};
  double* asks[] = {&value.AskPrice1, &value.AskPrice2, &value.AskPrice3,
                    &value.AskPrice4, &value.AskPrice5};
  int* bid_sizes[] = {&value.BidVolume1, &value.BidVolume2, &value.BidVolume3,
                      &value.BidVolume4, &value.BidVolume5};
  int* ask_sizes[] = {&value.AskVolume1, &value.AskVolume2, &value.AskVolume3,
                      &value.AskVolume4, &value.AskVolume5};
  for (std::size_t i = 0; i < 5; ++i) {
    *bids[i] = 100.113 - static_cast<double>(i) * 0.01;
    *asks[i] = 100.223 + static_cast<double>(i) * 0.01;
    *bid_sizes[i] = static_cast<int>(11 + i);
    *ask_sizes[i] = static_cast<int>(21 + i);
  }
  return value;
}

md::WtLiveOptions ctp_options(md::Protocol protocol = md::Protocol::Ctp,
                              std::size_t capacity = 128) {
  md::WtLiveOptions options;
  options.protocol = protocol;
  options.source_id = protocol == md::Protocol::OpenCtp ? 12 : 11;
  options.queue_capacity = capacity;
  options.instruments.push_back({"SHFE", "rb2501", "rb", 1000, 1, 0.001, 10});
  return options;
}

md::WtLiveOptions xtp_options(std::size_t capacity = 128) {
  md::WtLiveOptions options;
  options.protocol = md::Protocol::Xtp;
  options.source_id = 21;
  options.queue_capacity = capacity;
  options.instruments.push_back({"SSE", "600000", "600000", 1000, 1, 0.001, 1});
  return options;
}

ParserCTP& ctp_parser(md::WtLiveAdapter& adapter) {
  auto* parser = dynamic_cast<ParserCTP*>(adapter.native_parser());
  CHECK_TRUE(parser != nullptr);
  return *parser;
}

ParserCTP& ctp_parser(md::WtLiveRuntime& runtime) {
  auto* parser = dynamic_cast<ParserCTP*>(runtime.native_parser());
  CHECK_TRUE(parser != nullptr);
  return *parser;
}

ParserXTP& xtp_parser(md::WtLiveAdapter& adapter) {
  auto* parser = dynamic_cast<ParserXTP*>(adapter.native_parser());
  CHECK_TRUE(parser != nullptr);
  return *parser;
}

void check_ctp_quote(const md::MarketEvent& event, md::Protocol protocol) {
  CHECK_TRUE(event.protocol == protocol);
  CHECK_TRUE(event.kind == md::EventKind::Quote);
  CHECK_TRUE(event.instrument_id == 1 && event.source_id == (protocol == md::Protocol::Ctp ? 11 : 12));
  CHECK_TRUE(event.last_price == 100123 && event.open_price == 99900);
  CHECK_TRUE(event.high_price == 101100 && event.low_price == 99800);
  CHECK_TRUE(event.pre_close_price == 99700);
  CHECK_TRUE(event.upper_limit_price == 110000 && event.lower_limit_price == 90000);
  CHECK_TRUE(event.total_volume == 1234 && event.total_turnover == 987654321);
  CHECK_TRUE(event.open_interest == 456 && event.depth == 5);
  CHECK_TRUE(event.exchange_time_ns == md::wts_time_to_epoch_ns(20240102, 93001234, 480));
  CHECK_TRUE(event.receive_time_ns > 0);
  for (std::size_t i = 0; i < 5; ++i) {
    const auto offset = static_cast<std::int64_t>(i);
    CHECK_TRUE(event.bid_prices[i] == 100113 - offset * 10);
    CHECK_TRUE(event.ask_prices[i] == 100223 + offset * 10);
    CHECK_TRUE(event.bid_quantities[i] == static_cast<std::int64_t>(11 + i));
    CHECK_TRUE(event.ask_quantities[i] == static_cast<std::int64_t>(21 + i));
  }
  for (std::size_t i = 5; i < md::kMaxDepth; ++i) {
    CHECK_TRUE(event.bid_prices[i] == 0 && event.ask_prices[i] == 0);
  }
}

void test_ctp_and_openctp_projection_after_release() {
  for (const auto protocol : {md::Protocol::Ctp, md::Protocol::OpenCtp}) {
    Recorder recorder;
    md::WtLiveAdapter adapter(ctp_options(protocol),
                              [&recorder](const md::MarketEvent& event) {
                                recorder.on_event(event);
                              });
    CHECK_TRUE(adapter.capabilities().depth == 5);
    CHECK_TRUE(adapter.capabilities().supports_snapshot);
    CHECK_TRUE(!adapter.capabilities().supports_incremental);
    CHECK_TRUE(adapter.capabilities().external_connection);
    CHECK_TRUE(!adapter.connect());  // Uninitialized offline adapters never open a connection.

    auto quote = ctp_quote();
    ctp_parser(adapter).OnRtnDepthMarketData(&quote);
    CHECK_TRUE(recorder.size() == 0);
    CHECK_TRUE(adapter.start());
    CHECK_TRUE(recorder.wait(1));
    adapter.stop();
    const auto events = recorder.events();
    CHECK_TRUE(events.size() == 1);
    check_ctp_quote(events[0], protocol);
    CHECK_TRUE(adapter.stats().delivered == 1 && adapter.stats().rejected == 0);
  }
}

XTPMD xtp_quote() {
  XTPMD value{};
  value.exchange_id = XTP_EXCHANGE_SH;
  std::strcpy(value.ticker, "600000");
  value.data_time = 20240102093001234LL;
  value.last_price = 10.123;
  value.pre_close_price = 10.0;
  value.open_price = 10.01;
  value.high_price = 10.2;
  value.low_price = 9.99;
  value.upper_limit_price = 11.0;
  value.lower_limit_price = 9.0;
  value.qty = 9999;
  value.turnover = 123456.78;
  for (std::size_t i = 0; i < 10; ++i) {
    value.bid[i] = 10.113 - static_cast<double>(i) * 0.01;
    value.ask[i] = 10.223 + static_cast<double>(i) * 0.01;
    value.bid_qty[i] = static_cast<std::int64_t>(100 + i);
    value.ask_qty[i] = static_cast<std::int64_t>(200 + i);
  }
  return value;
}

void test_xtp_ten_depth_and_fifty_item_queue() {
  Recorder recorder;
  md::WtLiveAdapter adapter(xtp_options(), [&recorder](const md::MarketEvent& event) {
    recorder.on_event(event);
  });
  CHECK_TRUE(adapter.capabilities().depth == 10);
  CHECK_TRUE(adapter.capabilities().supports_incremental);
  CHECK_TRUE(adapter.capabilities().continuity == md::Continuity::Session);

  auto quote = xtp_quote();
  std::vector<std::int64_t> bid_queue(60);
  for (std::size_t i = 0; i < bid_queue.size(); ++i) bid_queue[i] = i + 1;
  xtp_parser(adapter).OnDepthMarketData(&quote, bid_queue.data(), 60, 60, nullptr, 0, 0);
  CHECK_TRUE(recorder.size() == 0);
  CHECK_TRUE(adapter.start());
  CHECK_TRUE(recorder.wait(2));
  adapter.stop();
  const auto events = recorder.events();
  CHECK_TRUE(events.size() == 2);

  const auto& snapshot = events[0];
  CHECK_TRUE(snapshot.protocol == md::Protocol::Xtp && snapshot.kind == md::EventKind::Quote);
  CHECK_TRUE(snapshot.last_price == 10123 && snapshot.total_volume == 9999);
  CHECK_TRUE(snapshot.total_turnover == 12345678 && snapshot.depth == 10);
  CHECK_TRUE(snapshot.exchange_time_ns == md::wts_time_to_epoch_ns(20240102, 93001234, 480));
  CHECK_TRUE(snapshot.bid_prices[9] == 10023 && snapshot.ask_prices[9] == 10313);
  CHECK_TRUE(snapshot.bid_quantities[9] == 109 && snapshot.ask_quantities[9] == 209);

  const auto& queue = events[1];
  CHECK_TRUE(queue.kind == md::EventKind::OrderBookDelta && queue.side == md::Side::Buy);
  CHECK_TRUE(queue.order_price == 10113 && queue.order_quantity == 50);
  CHECK_TRUE(queue.total_volume == 60 && queue.order_action == md::OrderAction::Replace);
  for (std::size_t i = 0; i < queue.queue_volumes.size(); ++i) {
    CHECK_TRUE(queue.queue_volumes[i] == static_cast<std::int64_t>(i + 1));
  }
}

void test_xtp_tick_by_tick_after_release() {
  Recorder recorder;
  md::WtLiveAdapter adapter(xtp_options(), [&recorder](const md::MarketEvent& event) {
    recorder.on_event(event);
  });
  auto& parser = xtp_parser(adapter);

  XTPTBT entrust{};
  entrust.exchange_id = XTP_EXCHANGE_SH;
  std::strcpy(entrust.ticker, "600000");
  entrust.data_time = 20240102093001234LL;
  entrust.type = XTP_TBT_ENTRUST;
  entrust.entrust.seq = 88;
  entrust.entrust.price = 10.21;
  entrust.entrust.qty = 300;
  entrust.entrust.side = 'B';
  entrust.entrust.ord_type = 'A';
  entrust.entrust.order_no = 777;
  parser.OnTickByTick(&entrust);

  XTPTBT trade{};
  trade.exchange_id = XTP_EXCHANGE_SH;
  std::strcpy(trade.ticker, "600000");
  trade.data_time = 20240102093001235LL;
  trade.type = XTP_TBT_TRADE;
  trade.trade.seq = 89;
  trade.trade.price = 10.22;
  trade.trade.qty = 200;
  trade.trade.trade_flag = 'B';
  trade.trade.bid_no = 111;
  trade.trade.ask_no = 222;
  parser.OnTickByTick(&trade);

  trade.trade.seq = 90;
  trade.trade.trade_flag = '4';
  parser.OnTickByTick(&trade);
  CHECK_TRUE(recorder.size() == 0);
  CHECK_TRUE(adapter.start());
  CHECK_TRUE(recorder.wait(3));
  adapter.stop();
  const auto events = recorder.events();
  CHECK_TRUE(events.size() == 3);

  CHECK_TRUE(events[0].kind == md::EventKind::Order && events[0].order_reference == 88);
  CHECK_TRUE(events[0].source_sequence == 88 && events[0].order_price == 10210);
  CHECK_TRUE(events[0].order_quantity == 300 && events[0].side == md::Side::Buy);
  CHECK_TRUE(events[0].order_action == md::OrderAction::Add && events[0].state_code == 'A');

  CHECK_TRUE(events[1].kind == md::EventKind::Trade && events[1].source_sequence == 89);
  CHECK_TRUE(events[1].trade_price == 10220 && events[1].trade_quantity == 200);
  CHECK_TRUE(events[1].bid_order_reference == 111 && events[1].ask_order_reference == 222);
  CHECK_TRUE(events[1].side == md::Side::Buy && events[1].state_code == 'M');
  CHECK_TRUE(events[1].order_action == md::OrderAction::Execute);
  CHECK_TRUE(events[2].source_sequence == 90 && events[2].side == md::Side::Unknown);
  CHECK_TRUE(events[2].state_code == 'C' && events[2].order_action == md::OrderAction::Cancel);
}

void test_invalid_and_out_of_range_inputs() {
  Recorder recorder;
  md::WtLiveAdapter adapter(ctp_options(), [&recorder](const md::MarketEvent& event) {
    recorder.on_event(event);
  });
  auto& parser = ctp_parser(adapter);

  auto quote = ctp_quote();
  quote.LastPrice = std::numeric_limits<double>::quiet_NaN();
  parser.OnRtnDepthMarketData(&quote);
  quote = ctp_quote();
  quote.LastPrice = std::numeric_limits<double>::infinity();
  parser.OnRtnDepthMarketData(&quote);
  quote = ctp_quote();
  quote.LastPrice = -1;
  parser.OnRtnDepthMarketData(&quote);
  quote = ctp_quote();
  std::strcpy(quote.UpdateTime, "25:00:00");
  parser.OnRtnDepthMarketData(&quote);
  quote = ctp_quote();
  quote.BidPrice2 = quote.BidPrice1 + 1;
  parser.OnRtnDepthMarketData(&quote);
  CHECK_TRUE(adapter.stats().rejected == 5 && adapter.stats().pending == 0);
  quote = ctp_quote();
  std::strcpy(quote.InstrumentID, "unknown");
  parser.OnRtnDepthMarketData(&quote);  // Filtered by the parser before reaching the bridge.
  adapter.stop();
  CHECK_TRUE(adapter.stats().rejected == 5 && adapter.stats().delivered == 0);
  CHECK_TRUE(recorder.size() == 0);

  md::InstrumentRegistry registry;
  registry.register_instrument("TEST", "OVR", 10000, 1);
  md::WtsProjector projector(registry, md::Protocol::Ctp, 1);
  wtp::WTSTickData tick;
  tick.setCode("OVR");
  auto& raw = tick.getTickStruct();
  std::strcpy(raw.exchg, "TEST");
  raw.action_date = 20240102;
  raw.action_time = 93001000;
  raw.price = std::numeric_limits<double>::max();
  md::MarketEvent event{};
  CHECK_TRUE(!projector.project(tick, event).accepted);

  md::WtsParserBridge null_bridge(
      md::WtsProjector(registry, md::Protocol::Ctp, 1),
      [](const md::MarketEvent&) { return true; });
  null_bridge.handleQuote(nullptr, 1);
  null_bridge.handleOrderQueue(nullptr);
  null_bridge.handleOrderDetail(nullptr);
  null_bridge.handleTransaction(nullptr);
  CHECK_TRUE(null_bridge.rejected() == 4);
}

class TemporaryDirectory {
 public:
  explicit TemporaryDirectory(const char* name) {
    const auto unique = std::chrono::steady_clock::now().time_since_epoch().count();
    path = std::filesystem::path("/tmp") /
           ("project1-wts-" + std::string(name) + "-" + std::to_string(unique));
    std::filesystem::create_directories(path);
  }

  ~TemporaryDirectory() {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
  }

  std::filesystem::path path;
};

void check_same_journal_payload(md::MarketEvent persisted, md::MarketEvent delivered) {
  persisted.record_index = 0;
  persisted.record_offset = 0;
  persisted.dispatch_time_ns = 0;
  persisted.consume_time_ns = 0;
  delivered.record_index = 0;
  delivered.record_offset = 0;
  delivered.dispatch_time_ns = 0;
  delivered.consume_time_ns = 0;
  CHECK_TRUE(std::memcmp(&persisted, &delivered, sizeof(md::MarketEvent)) == 0);
}

void test_normalized_journal_native_callbacks_and_recovery() {
  TemporaryDirectory temporary("normalized");
  const auto path = temporary.path / "normalized.log";
  Recorder recorder;
  md::WtRuntimeStats stats;
  {
    md::WtRuntimeOptions options;
    options.live = ctp_options();
    options.normalized_journal_path = path.string();
    options.normalized_journal_queue_capacity = 8;
    md::WtLiveRuntime runtime(options, [&recorder](const md::MarketEvent& event) {
      recorder.on_event(event);
    });
    auto quote = ctp_quote();
    ctp_parser(runtime).OnRtnDepthMarketData(&quote);
    ctp_parser(runtime).OnRtnDepthMarketData(&quote);
    CHECK_TRUE(runtime.start());
    CHECK_TRUE(recorder.wait(2));
    runtime.stop();
    stats = runtime.stats();
    CHECK_TRUE(stats.delivered == 2 && stats.preprocessed == 2);
    CHECK_TRUE(stats.journal.accepted == 2 && stats.journal.written == 2);
    CHECK_TRUE(stats.journal.dropped == 0 && !stats.journal.failed);
    CHECK_TRUE(stats.journal.closed && stats.journal.pending == 0);
    CHECK_TRUE(stats.journal.queue_capacity == 8);
  }

  const auto live = recorder.events();
  const auto replayed = md::AsyncJournal::replay(path);
  CHECK_TRUE(replayed.recovery.status == md::RecoveryStatus::Ok);
  CHECK_TRUE(replayed.events.size() == 2 && live.size() == 2);
  for (std::size_t index = 0; index < live.size(); ++index) {
    CHECK_TRUE(live[index].local_sequence == index + 1);
    CHECK_TRUE(replayed.events[index].local_sequence == live[index].local_sequence);
    check_ctp_quote(replayed.events[index], md::Protocol::Ctp);
    check_same_journal_payload(replayed.events[index], live[index]);
  }
  const auto recovered = md::AsyncJournal::recover(path);
  CHECK_TRUE(recovered.status == md::RecoveryStatus::Ok && recovered.last_local_sequence == 2);
  md::AsyncJournal reopened(path, 8);
  CHECK_TRUE(reopened.last_local_sequence() == 2);
  reopened.close();
}

void test_normalized_journal_full_queue_isolated_from_delivery() {
  TemporaryDirectory temporary("bounded");
  const auto path = temporary.path / "bounded.log";
  constexpr std::size_t count = 4096;
  Recorder recorder;
  md::WtRuntimeOptions options;
  options.live = ctp_options(md::Protocol::Ctp, 8192);
  options.normalized_journal_path = path.string();
  options.normalized_journal_queue_capacity = 1;
  md::WtLiveRuntime runtime(options, [&recorder](const md::MarketEvent& event) {
    recorder.on_event(event);
  });
  auto quote = ctp_quote();
  for (std::size_t index = 0; index < count; ++index) {
    ctp_parser(runtime).OnRtnDepthMarketData(&quote);
  }
  CHECK_TRUE(runtime.start());
  CHECK_TRUE(recorder.wait(count, std::chrono::seconds(20)));
  runtime.stop();

  const auto stats = runtime.stats();
  CHECK_TRUE(stats.delivered == count && stats.preprocessed == count);
  CHECK_TRUE(stats.preprocess_rejected == 0 && stats.control_dropped == 0);
  CHECK_TRUE(stats.journal.dropped > 0 && stats.journal.failed);
  CHECK_TRUE(stats.journal.accepted + stats.journal.dropped == count);
  CHECK_TRUE(stats.journal.written == stats.journal.accepted);
  CHECK_TRUE(stats.journal.closed && stats.journal.pending == 0);
  const auto live = recorder.events();
  const auto replayed = md::AsyncJournal::replay(path);
  CHECK_TRUE(replayed.recovery.status == md::RecoveryStatus::Ok);
  CHECK_TRUE(replayed.events.size() == stats.journal.accepted);
  for (std::size_t index = 0; index < count; ++index) {
    CHECK_TRUE(live[index].local_sequence == index + 1);
  }
  for (std::size_t index = 0; index < replayed.events.size(); ++index) {
    CHECK_TRUE(replayed.events[index].local_sequence == index + 1);
    check_same_journal_payload(replayed.events[index], live[index]);
  }
}

void test_backpressure_and_single_callback_thread() {
  Recorder blocked;
  md::WtLiveAdapter bounded(ctp_options(md::Protocol::Ctp, 1),
                             [&blocked](const md::MarketEvent& event) {
                               blocked.on_event(event);
                             });
  auto quote = ctp_quote();
  ctp_parser(bounded).OnRtnDepthMarketData(&quote);
  ctp_parser(bounded).OnRtnDepthMarketData(&quote);
  CHECK_TRUE(bounded.stats().pending == 1);
  CHECK_TRUE(bounded.stats().backpressure_failures == 1);
  CHECK_TRUE(bounded.start());
  CHECK_TRUE(blocked.wait(1));
  bounded.stop();
  CHECK_TRUE(bounded.stats().delivered == 1 && bounded.stats().pending == 0);

  Recorder recorder;
  md::WtLiveAdapter adapter(ctp_options(md::Protocol::Ctp, 2048),
                             [&recorder](const md::MarketEvent& event) {
                               recorder.on_event(event);
                             });
  CHECK_TRUE(adapter.start());
  for (int i = 0; i < 200; ++i) ctp_parser(adapter).OnRtnDepthMarketData(&quote);
  CHECK_TRUE(recorder.wait(200));
  adapter.stop();
  CHECK_TRUE(adapter.stats().delivered == 200);
  CHECK_TRUE(adapter.stats().backpressure_failures == 0);
  const auto threads = recorder.threads();
  CHECK_TRUE(threads.size() == 200);
  CHECK_TRUE(std::all_of(threads.begin(), threads.end(), [&threads](std::thread::id id) {
    return id == threads.front();
  }));
  CHECK_TRUE(threads.front() != std::this_thread::get_id());
}

}  // namespace

int main() {
  const std::vector<std::pair<const char*, void (*)()>> tests = {
      {"ctp/openctp projection after release", test_ctp_and_openctp_projection_after_release},
      {"xtp depth and 50-item queue", test_xtp_ten_depth_and_fifty_item_queue},
      {"xtp tick-by-tick after release", test_xtp_tick_by_tick_after_release},
      {"invalid and out-of-range inputs", test_invalid_and_out_of_range_inputs},
      {"normalized journal native callbacks and recovery",
       test_normalized_journal_native_callbacks_and_recovery},
      {"normalized journal full queue isolation",
       test_normalized_journal_full_queue_isolated_from_delivery},
      {"backpressure and single callback thread", test_backpressure_and_single_callback_thread},
  };
  int failures = 0;
  for (const auto& [name, test] : tests) {
    try {
      test();
      std::cout << "[PASS] " << name << '\n';
    } catch (const std::exception& error) {
      ++failures;
      std::cerr << "[FAIL] " << name << ": " << error.what() << '\n';
    }
  }
  std::cout << "wts_tests: " << (tests.size() - static_cast<std::size_t>(failures)) << "/"
            << tests.size() << " passed\n";
  return failures == 0 ? 0 : 1;
}
