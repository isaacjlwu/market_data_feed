#include "market/storage/external_store.h"
#include "market/storage/hot_cache.h"
#include "market/storage/recovery.h"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <limits>
#include <new>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {

std::atomic<std::uint64_t> new_calls{0};
std::atomic<std::uint64_t> delete_calls{0};

void* allocate(std::size_t size) {
  new_calls.fetch_add(1, std::memory_order_relaxed);
  if (void* memory = std::malloc(size)) {
    return memory;
  }
  throw std::bad_alloc();
}

void release(void* memory) noexcept {
  if (memory != nullptr) {
    delete_calls.fetch_add(1, std::memory_order_relaxed);
    std::free(memory);
  }
}

}  // namespace

void* operator new(std::size_t size) { return allocate(size); }
void* operator new[](std::size_t size) { return allocate(size); }
void operator delete(void* memory) noexcept { release(memory); }
void operator delete[](void* memory) noexcept { release(memory); }
void operator delete(void* memory, std::size_t) noexcept { release(memory); }
void operator delete[](void* memory, std::size_t) noexcept { release(memory); }

namespace {

#define CHECK(expression)                                                       \
  do {                                                                          \
    if (!(expression)) {                                                        \
      throw std::runtime_error(std::string(__FILE__) + ":" +                   \
                               std::to_string(__LINE__) +                       \
                               ": CHECK failed: " #expression);                 \
    }                                                                           \
  } while (false)

namespace fs = std::filesystem;
using md::AsyncJournal;
using md::EventKind;
using md::MarketEvent;
using namespace md::storage;

MarketEvent make_event(std::uint64_t sequence, std::uint32_t instrument = 1,
                       EventKind kind = EventKind::Quote) {
  MarketEvent event{};
  event.protocol = md::Protocol::Itch;
  event.kind = kind;
  event.continuity = md::Continuity::Strict;
  event.source_id = 7;
  event.instrument_id = instrument;
  event.channel_id = 3;
  event.session_id = 100;
  event.local_sequence = sequence;
  event.source_sequence = static_cast<std::int64_t>(9000 + sequence);
  event.exchange_time_ns = static_cast<std::int64_t>(1000 + sequence * 10);
  event.receive_time_ns = static_cast<std::int64_t>(2000 + sequence * 10);
  event.last_price = static_cast<std::int64_t>(instrument * 100000 + sequence);
  event.bid_prices[0] = event.last_price - 1;
  event.ask_prices[0] = event.last_price + 1;
  event.bid_quantities[0] = 100;
  event.ask_quantities[0] = 200;
  event.depth = 1;
  event.trade_price = event.last_price;
  event.trade_quantity = static_cast<std::int64_t>(sequence * 10);
  event.side = md::Side::Buy;
  event.update_action = md::UpdateAction::Change;
  return event;
}

MarketEvent full_event() {
  MarketEvent event = make_event(42, 7, EventKind::OrderBookDelta);
  event.protocol = md::Protocol::Fix;
  event.continuity = md::Continuity::Session;
  event.session_state = md::SessionState::Synchronizing;
  event.source_id = 65535;
  event.flags = 65500;
  event.channel_id = 99;
  event.price_scale = 1000000;
  event.quantity_scale = 100;
  event.amount_scale = 10000;
  event.session_id = (std::numeric_limits<std::uint64_t>::max)() - 1;
  event.source_sequence = -99;
  event.exchange_time_ns = -1;
  event.receive_time_ns = 123456789;
  event.send_mono_ns = 100;
  event.preprocess_time_ns = 101;
  event.dispatch_time_ns = 102;
  event.consume_time_ns = 103;
  event.record_offset = (std::numeric_limits<std::uint64_t>::max)();
  event.record_index = 41;
  event.open_price = 10;
  event.high_price = 20;
  event.low_price = 5;
  event.pre_close_price = 11;
  event.upper_limit_price = 30;
  event.lower_limit_price = 2;
  event.total_volume = 1000;
  event.total_turnover = 100000;
  event.open_interest = 55;
  event.depth = md::kMaxDepth;
  event.side = md::Side::Sell;
  event.order_action = md::OrderAction::Replace;
  event.update_action = md::UpdateAction::Delete;
  for (std::size_t index = 0; index < md::kMaxDepth; ++index) {
    event.bid_prices[index] = static_cast<std::int64_t>(1000 + index);
    event.ask_prices[index] = static_cast<std::int64_t>(2000 + index);
    event.bid_quantities[index] = static_cast<std::int64_t>(3000 + index);
    event.ask_quantities[index] = static_cast<std::int64_t>(4000 + index);
  }
  for (std::size_t index = 0; index < event.queue_volumes.size(); ++index) {
    event.queue_volumes[index] = static_cast<std::int64_t>(5000 + index);
  }
  event.trade_price = 1234;
  event.trade_quantity = 888;
  event.order_price = 1235;
  event.order_quantity = 999;
  event.order_reference = (std::numeric_limits<std::uint64_t>::max)();
  event.new_order_reference = 71;
  event.bid_order_reference = 72;
  event.ask_order_reference = 73;
  event.tracking_number = 74;
  event.stock_locate = 75;
  event.state_code = 'A';
  event.entry_type = '1';
  event.flags_code[0] = 'F';
  event.flags_code[1] = 'L';
  event.flags_code[2] = 'A';
  event.flags_code[3] = 'G';
  return event;
}

class TemporaryDirectory {
 public:
  explicit TemporaryDirectory(std::string_view name) {
    path = fs::temp_directory_path() /
           ("project1-storage-" + std::string(name) + "-" + std::to_string(::getpid()));
    fs::remove_all(path);
    fs::create_directories(path);
  }
  ~TemporaryDirectory() {
    std::error_code ignored;
    fs::remove_all(path, ignored);
  }
  fs::path path;
};

void append(AsyncJournal& journal, const MarketEvent& event) {
  CHECK(journal.append(event).has_value());
}

void check_same(const MarketEvent& left, const MarketEvent& right) {
  CHECK(std::memcmp(&left, &right, sizeof(MarketEvent)) == 0);
}

void test_hot_cache_ranges_and_latest() {
  HotCache cache(HotCacheConfig{4, 4, 0});
  CHECK(cache.publish(make_event(1, 1, EventKind::Quote)));
  CHECK(cache.publish(make_event(2, 1, EventKind::Trade)));
  CHECK(cache.publish(make_event(3, 2, EventKind::OrderBookDelta)));
  CHECK(cache.publish(make_event(4, 2, EventKind::Quote)));
  CHECK(cache.publish(make_event(5, 1, EventKind::Quote)));
  CHECK(cache.size() == 4 && cache.capacity() == 4);
  CHECK(cache.oldest_sequence() == 2 && cache.newest_sequence() == 5);
  CHECK(cache.find_sequence(1) == nullptr);
  CHECK(cache.find_sequence(3) != nullptr);
  CHECK(cache.find_sequence(6) == nullptr);
  CHECK(cache.latest_quote(1)->local_sequence == 5);
  CHECK(cache.latest_trade(1)->local_sequence == 2);
  CHECK(cache.latest_order_book(2)->local_sequence == 3);
  CHECK(cache.latest_quote(2)->local_sequence == 4);
  CHECK(cache.latest_trade(2) == nullptr);
  CHECK(cache.latest_quote(99) == nullptr);

  const auto sequence = cache.read_sequence_range(3, 4);
  CHECK(sequence.size() == 2 && sequence[0].local_sequence == 3 &&
        sequence[1].local_sequence == 4);
  const auto instrument = cache.read_instrument_range(1, 2, 5);
  CHECK(instrument.size() == 2 && instrument[0].kind == EventKind::Trade &&
        instrument[1].local_sequence == 5);
  const auto time = cache.read_time_range(1030, 1050);
  CHECK(time.size() == 3 && time.front().local_sequence == 3);
  CHECK(cache.read_sequence_range(6, 8).empty());
  CHECK(cache.read_sequence_range(5, 4).empty());
  CHECK(cache.read_time_range(20, 10).empty());
  CHECK(cache.read_instrument_range(99).empty());
  CHECK(cache.stats().evicted_by_capacity == 1);

  CHECK(!cache.publish(make_event(5, 1)));
  CHECK(!cache.publish(make_event(4, 1)));
  CHECK(!cache.publish(make_event(0, 1)));
  CHECK(cache.newest_sequence() == 5 && cache.stats().rejected == 3);

  HotCache exhausted(HotCacheConfig{4, 1, 0});
  CHECK(exhausted.publish(make_event(1, 1)));
  CHECK(!exhausted.publish(make_event(2, 2)));
  CHECK(exhausted.size() == 1 && exhausted.newest_sequence() == 1);
  CHECK(exhausted.publish(make_event(3, 1, EventKind::Trade)));
}

void test_hot_cache_retention_catch_up_and_bounds() {
  HotCache cache(HotCacheConfig{10, 4, 100});
  MarketEvent first = make_event(1, 1);
  MarketEvent second = make_event(2, 2);
  MarketEvent third = make_event(3, 3);
  first.receive_time_ns = 1000;
  second.receive_time_ns = 1050;
  third.receive_time_ns = 1111;
  CHECK(cache.publish(first));
  CHECK(cache.publish(second));
  CHECK(cache.publish(third));
  CHECK(cache.size() == 2 && cache.oldest_sequence() == 2);
  CHECK(cache.stats().evicted_by_time == 1);
  CHECK(cache.latest_quote(1) != nullptr &&
        cache.latest_quote(1)->local_sequence == 1);

  HotCache recent(3);
  for (std::uint64_t sequence = 1; sequence <= 5; ++sequence) {
    CHECK(recent.publish(make_event(sequence, static_cast<std::uint32_t>(sequence % 2 + 1))));
  }
  auto catch_up = recent.catch_up(0);
  CHECK(catch_up.gap && catch_up.events.size() == 3 &&
        catch_up.events.front().local_sequence == 3 && catch_up.next_sequence == 6);
  catch_up = recent.catch_up(3, 1);
  CHECK(!catch_up.gap && catch_up.events.size() == 1 &&
        catch_up.events.front().local_sequence == 4 && catch_up.next_sequence == 5 &&
        catch_up.has_more);
  catch_up = recent.catch_up(5);
  CHECK(catch_up.events.empty() && catch_up.next_sequence == 6 && !catch_up.has_more);
  catch_up = recent.catch_up((std::numeric_limits<std::uint64_t>::max)());
  CHECK(catch_up.events.empty() &&
        catch_up.next_sequence == (std::numeric_limits<std::uint64_t>::max)());
  const auto filtered = recent.catch_up_instrument(2, 2);
  CHECK(filtered.events.size() == 2 && filtered.events[0].local_sequence == 3 &&
        filtered.events[1].local_sequence == 5);
  CHECK(recent.catch_up(100).events.empty());
  CHECK(recent.catch_up(2, 0).has_more);

  HotCache empty(1);
  const auto empty_result = empty.catch_up(0);
  CHECK(empty.empty() && empty.oldest_sequence() == 0 && empty.newest_sequence() == 0);
  CHECK(empty_result.events.empty() && !empty_result.gap && empty_result.next_sequence == 1);

  bool invalid_capacity = false;
  try {
    HotCache invalid(0);
  } catch (const std::invalid_argument&) {
    invalid_capacity = true;
  }
  CHECK(invalid_capacity);
}

void test_hot_cache_has_no_steady_state_allocation() {
  HotCache cache(HotCacheConfig{16, 4, 0});
  for (std::uint64_t sequence = 1; sequence <= 64; ++sequence) {
    const auto kind = sequence % 3 == 0 ? EventKind::Trade
                                        : (sequence % 3 == 1 ? EventKind::Quote
                                                             : EventKind::OrderBookDelta);
    CHECK(cache.publish(make_event(sequence, static_cast<std::uint32_t>(sequence % 4), kind)));
  }
  const auto before_new = new_calls.load(std::memory_order_relaxed);
  const auto before_delete = delete_calls.load(std::memory_order_relaxed);
  for (std::uint64_t sequence = 65; sequence < 10065; ++sequence) {
    MarketEvent event = make_event(sequence, static_cast<std::uint32_t>(sequence % 4),
                                   sequence % 2 == 0 ? EventKind::Trade : EventKind::Quote);
    if (!cache.publish(event)) {
      throw std::runtime_error("hot cache publish rejected measured input");
    }
  }
  CHECK(new_calls.load(std::memory_order_relaxed) == before_new);
  CHECK(delete_calls.load(std::memory_order_relaxed) == before_delete);
  CHECK(cache.size() == 16 && cache.newest_sequence() == 10064);
}

void test_normalized_hash_and_field_comparison() {
  const MarketEvent live = full_event();
  MarketEvent replayed = live;
  replayed.send_mono_ns = 901;
  replayed.preprocess_time_ns = 902;
  replayed.dispatch_time_ns = 903;
  replayed.consume_time_ns = 904;
  replayed.record_offset = 123456;
  replayed.record_index = 987;
  CHECK(normalized_hash(live) == normalized_hash(replayed));
  CHECK(compare_normalized(live, replayed).equivalent());
  const std::array<MarketEvent, 2> events{{live, replayed}};
  CHECK(normalized_hash(std::span<const MarketEvent>(events)) ==
        normalized_hash(std::span<const MarketEvent>(events)));
  replayed.last_price += 1;
  replayed.bid_prices[2] += 1;
  const auto comparison = compare_normalized(live, replayed);
  CHECK(!comparison.equivalent() && comparison.differences.size() == 2);
  CHECK(comparison.differences[0].field == "last_price");
  CHECK(comparison.differences[1].field == "bid_prices[2]");
  CHECK(normalized_hash(live) != normalized_hash(replayed));
}

void write_journal(const fs::path& path, std::uint64_t count,
                   const fs::path& snapshot_path = {}, std::uint64_t snapshot_at = 0) {
  AsyncJournal journal(path, 32);
  for (std::uint64_t sequence = 1; sequence <= count; ++sequence) {
    const auto kind = sequence % 5 == 0
                          ? EventKind::OrderBookDelta
                          : (sequence % 4 == 0 ? EventKind::Trade : EventKind::Quote);
    append(journal, make_event(sequence, static_cast<std::uint32_t>(sequence % 3 + 1), kind));
    if (sequence == snapshot_at) {
      static_cast<void>(journal.write_snapshot(snapshot_path));
    }
  }
  journal.close();
}

void test_recovery_snapshot_increment_and_filters() {
  TemporaryDirectory temporary("snapshot");
  const auto journal_path = temporary.path / "market.log";
  const auto snapshot_path = temporary.path / "market.snapshot";
  write_journal(journal_path, 10, snapshot_path, 4);
  const auto full = AsyncJournal::replay(journal_path);
  RecoveryPlanner planner(journal_path, snapshot_path);
  RecoveryReader reader(journal_path);

  const auto restored = reader.read(planner.plan());
  CHECK(restored.events.size() == 6 && restored.events.front().local_sequence == 5);
  CHECK(restored.snapshot_sequence == 4 && restored.next_sequence == 11);
  CHECK(restored.scanned_through_sequence == 10);
  CHECK(restored.normalized_hash ==
        normalized_hash(std::span<const MarketEvent>(full.events).subspan(4)));
  CHECK(restored.latest_quotes.size() == full.latest_quotes.size());
  for (std::size_t index = 0; index < restored.latest_quotes.size(); ++index) {
    CHECK(compare_normalized(restored.latest_quotes[index], full.latest_quotes[index]).equivalent());
  }

  ReplayRequest from_eight;
  from_eight.from_sequence = 8;
  const auto late = reader.read(planner.plan(from_eight));
  CHECK(late.events.size() == 3 && late.events.front().local_sequence == 8);
  CHECK(late.latest_quotes.size() == full.latest_quotes.size());

  ReplayRequest time;
  time.from_time_ns = 1060;
  time.to_time_ns = 1080;
  const auto by_time = reader.read(planner.plan(time));
  CHECK(by_time.events.size() == 3 && by_time.events.front().local_sequence == 6 &&
        by_time.events.back().local_sequence == 8);

  ReplayRequest instrument;
  instrument.instrument_id = 2;
  const auto by_instrument = reader.read(planner.plan(instrument));
  CHECK(by_instrument.events.size() == 2);
  CHECK(by_instrument.events[0].local_sequence == 7 &&
        by_instrument.events[1].local_sequence == 10);
  CHECK(std::all_of(by_instrument.latest_quotes.begin(), by_instrument.latest_quotes.end(),
                    [](const MarketEvent& event) { return event.instrument_id == 2; }));

  ReplayRequest limited;
  limited.max_events = 1;
  const auto first_page = reader.read(planner.plan(limited));
  CHECK(first_page.events.size() == 1 && first_page.events[0].local_sequence == 5 &&
        first_page.has_more && first_page.next_sequence == 6);

  const auto acknowledged = reader.read(planner.plan_after_ack(6));
  CHECK(!acknowledged.events.empty() && acknowledged.events.front().local_sequence == 7);
  CHECK(acknowledged.snapshot_sequence == 0 && acknowledged.events.size() == 4);
  const auto old_ack = reader.read(planner.plan_after_ack(2));
  CHECK(old_ack.snapshot_sequence == 0 && old_ack.events.size() == 8 &&
        old_ack.events.front().local_sequence == 3 &&
        old_ack.events.back().local_sequence == 10);
}

void test_recovery_empty_damage_and_ack_bounds() {
  TemporaryDirectory temporary("damage");
  RecoveryPlanner planner(temporary.path / "absent.log");
  RecoveryReader absent_reader(temporary.path / "absent.log");
  CHECK(absent_reader.read(planner.plan()).events.empty());

  ReplayRequest empty;
  empty.from_sequence = 99;
  CHECK(absent_reader.read(planner.plan(empty)).next_sequence == 99);

  const auto truncated_path = temporary.path / "truncated.log";
  write_journal(truncated_path, 5);
  const std::size_t record_size = md::kJournalHeaderSize + sizeof(MarketEvent);
  fs::resize_file(truncated_path, 5 * record_size - 3);
  RecoveryPlanner truncated_planner(truncated_path);
  RecoveryReader truncated_reader(truncated_path);
  auto recovered = truncated_reader.read(truncated_planner.plan());
  CHECK(recovered.recovery.status == md::RecoveryStatus::IncompleteTail);
  CHECK(recovered.events.size() == 4 && recovered.recovery.valid_bytes == 4 * record_size);
  const auto repaired = AsyncJournal::recover(truncated_path);
  CHECK(repaired.repaired && repaired.records == 4);
  CHECK(truncated_reader.read(truncated_planner.plan()).recovery.status == md::RecoveryStatus::Ok);

  const auto corrupt_path = temporary.path / "corrupt.log";
  write_journal(corrupt_path, 5);
  const auto corrupt_offset = 2 * record_size + md::kJournalHeaderSize + 3;
  {
    std::fstream file(corrupt_path, std::ios::in | std::ios::out | std::ios::binary);
    file.seekg(static_cast<std::streamoff>(corrupt_offset));
    char value = 0;
    file.read(&value, 1);
    CHECK(file.gcount() == 1);
    value ^= 0x55;
    file.seekp(static_cast<std::streamoff>(corrupt_offset));
    file.write(&value, 1);
    CHECK(file.good());
  }
  RecoveryPlanner corrupt_planner(corrupt_path);
  RecoveryReader corrupt_reader(corrupt_path);
  recovered = corrupt_reader.read(corrupt_planner.plan());
  CHECK(recovered.recovery.status == md::RecoveryStatus::CorruptRecord);
  CHECK(recovered.events.size() == 2 && recovered.recovery.records == 2);

  ReplayRequest reversed;
  reversed.from_sequence = 4;
  reversed.to_sequence = 3;
  CHECK(corrupt_reader.read(corrupt_planner.plan(reversed)).events.empty());
  ReplayRequest none;
  none.max_events = 0;
  const auto zero_page = corrupt_reader.read(corrupt_planner.plan(none));
  CHECK(zero_page.events.empty() && zero_page.has_more);
  const auto caught_up = corrupt_reader.read(corrupt_planner.plan_after_ack(99));
  CHECK(caught_up.events.empty() && caught_up.next_sequence == 100);
}

class MockTransport final : public Transport {
 public:
  using Handler = std::function<TransportResponse(const TransportRequest&, std::size_t)>;

  TransportResponse execute(const TransportRequest& request) override {
    requests.push_back(request);
    if (handler) {
      return handler(request, requests.size());
    }
    return TransportResponse{200, {}, {}};
  }

  std::vector<TransportRequest> requests{};
  Handler handler{};
};

std::string json_row(const MarketEvent& event) {
  auto transport = std::make_shared<MockTransport>();
  ExternalStoreConfig config;
  config.endpoint = "http://clickhouse.test";
  ClickHouseStore store(config, transport);
  const std::array<MarketEvent, 1> events{{event}};
  CHECK(store.insert(events).ok());
  const auto& body = transport->requests.at(0).body;
  const auto newline = body.find('\n');
  CHECK(newline != std::string::npos);
  std::string row = body.substr(newline + 1);
  if (!row.empty() && row.back() == '\n') {
    row.pop_back();
  }
  return row;
}

std::string dolphin_columnar_response(const std::string& row) {
  CHECK(row.size() >= 2 && row.front() == '{' && row.back() == '}');
  const std::string_view contents(row.data() + 1, row.size() - 2);
  std::vector<std::pair<std::string_view, std::string_view>> fields;
  std::size_t start = 0;
  int depth = 0;
  for (std::size_t index = 0; index <= contents.size(); ++index) {
    if (index < contents.size()) {
      if (contents[index] == '[') ++depth;
      if (contents[index] == ']') --depth;
    }
    if (index == contents.size() || (contents[index] == ',' && depth == 0)) {
      const auto field = contents.substr(start, index - start);
      const auto colon = field.find(':');
      CHECK(colon != std::string_view::npos);
      fields.emplace_back(field.substr(0, colon), field.substr(colon + 1));
      start = index + 1;
    }
  }
  std::string response = "{\"resultCode\":0,\"msg\":\"\",\"object\":[{\"value\":{";
  for (std::size_t index = 0; index < fields.size(); ++index) {
    if (index != 0) response.push_back(',');
    response += fields[index].first;
    response += ":[";
    response += fields[index].second;
    response.push_back(']');
  }
  response += "}}]}";
  return response;
}

void test_clickhouse_batch_query_and_errors() {
  auto transport = std::make_shared<MockTransport>();
  ExternalStoreConfig config;
  config.endpoint = "http://clickhouse.test";
  config.batch_size = 2;
  ClickHouseStore store(config, transport);
  std::vector<MarketEvent> events;
  for (std::uint64_t sequence = 1; sequence <= 5; ++sequence) {
    events.push_back(full_event());
    events.back().local_sequence = sequence;
    events.back().record_index = sequence - 1;
  }
  const auto inserted = store.insert(events);
  CHECK(inserted.ok() && inserted.rows == 5 && transport->requests.size() == 3);
  CHECK(transport->requests[0].method == "POST");
  CHECK(transport->requests[0].url == "http://clickhouse.test/?database=market_data");
  CHECK(transport->requests[0].body.find("INSERT INTO market_data.market_events") == 0);
  CHECK(transport->requests[0].body.find("FORMAT JSONEachRow\n") != std::string::npos);
  CHECK(transport->requests[2].body.find("FORMAT JSONEachRow\n") != std::string::npos);

  std::string rows;
  for (const auto& request : transport->requests) {
    rows += request.body.substr(request.body.find('\n') + 1);
  }
  transport->handler = [rows](const TransportRequest&, std::size_t) {
    return TransportResponse{200, rows, {}};
  };
  ExternalQuery query;
  query.from_sequence = 2;
  query.to_sequence = 5;
  query.instrument_id = 7;
  query.limit = 10;
  const auto selected = store.query(query);
  CHECK(selected.ok() && selected.events.size() == events.size());
  for (std::size_t index = 0; index < events.size(); ++index) {
    check_same(events[index], selected.events[index]);
  }
  CHECK(transport->requests.back().body.find("SELECT protocol,kind") == 0);
  CHECK(transport->requests.back().body.find("local_sequence >= 2") != std::string::npos);
  CHECK(transport->requests.back().body.find("instrument_id = 7") != std::string::npos);
  CHECK(transport->requests.back().body.find("LIMIT 10 FORMAT JSONEachRow") != std::string::npos);

  const auto request_count = transport->requests.size();
  CHECK(store.insert(std::span<const MarketEvent>{}).ok());
  query.limit = 0;
  CHECK(store.query(query).ok() && store.query(query).events.empty());
  CHECK(transport->requests.size() == request_count);

  transport->handler = [](const TransportRequest&, std::size_t) {
    return TransportResponse{200, "{\"protocol\":0}\n", {}};
  };
  CHECK(store.query(ExternalQuery{}).status == StoreStatus::InvalidResponse);
  transport->handler = [](const TransportRequest&, std::size_t) {
    return TransportResponse{500, "not exposed", {}};
  };
  CHECK(store.query(ExternalQuery{}).status == StoreStatus::TransportError);
  transport->handler = [](const TransportRequest&, std::size_t) {
    return TransportResponse{0, {}, "connection refused"};
  };
  CHECK(store.query(ExternalQuery{}).status == StoreStatus::TransportError);

  auto partial_transport = std::make_shared<MockTransport>();
  partial_transport->handler = [](const TransportRequest&, std::size_t call) {
    return TransportResponse{call == 2 ? 503 : 200, {}, {}};
  };
  ClickHouseStore partial(config, partial_transport);
  const auto partial_result = partial.insert(std::span<const MarketEvent>(events).first(3));
  CHECK(partial_result.status == StoreStatus::TransportError && partial_result.rows == 2);

  ClickHouseStore unavailable(ExternalStoreConfig{});
  CHECK(unavailable.insert(events).status == StoreStatus::Unavailable);
  CHECK(unavailable.query(ExternalQuery{}).status == StoreStatus::Unavailable);
}

void test_dolphindb_batch_query_and_errors() {
  auto transport = std::make_shared<MockTransport>();
  ExternalStoreConfig config;
  config.endpoint = "http://dolphindb.test";
  config.batch_size = 2;
  config.session_id = "session-1";
  DolphinDbStore store(config, transport);
  const std::array<MarketEvent, 3> events{{full_event(), full_event(), full_event()}};
  transport->handler = [](const TransportRequest&, std::size_t call) {
    return TransportResponse{200,
                             "{\"resultCode\":0,\"object\":[{\"value\":" +
                                 std::to_string(call == 1 ? 2 : 1) + "}]}",
                             {}};
  };
  const auto inserted = store.insert(events);
  CHECK(inserted.ok() && inserted.rows == 3 && transport->requests.size() == 2);
  CHECK(transport->requests[0].method == "POST");
  CHECK(transport->requests[0].url == config.endpoint);
  CHECK(transport->requests[0].body.find("\"sessionID\":\"session-1\"") == 0 ||
        transport->requests[0].body.find("\"sessionID\":\"session-1\"") == 1);
  CHECK(transport->requests[0].body.find("\"functionName\":\"executeScript\"") != std::string::npos);
  CHECK(transport->requests[0].body.find("table(") != std::string::npos);
  CHECK(transport->requests[0].body.find("loadTable") != std::string::npos);

  const std::string row = json_row(events[0]);
  transport->handler = [response = dolphin_columnar_response(row)](const TransportRequest&, std::size_t) {
    return TransportResponse{200, response, {}};
  };
  ExternalQuery query;
  query.instrument_id = 7;
  query.limit = 1;
  const auto selected = store.query(query);
  CHECK(selected.ok() && selected.events.size() == 1);
  check_same(events[0], selected.events[0]);
  CHECK(transport->requests.back().body.find("select top 1") != std::string::npos);
  CHECK(transport->requests.back().body.find("instrument_id = 7") != std::string::npos);

  transport->handler = [row](const TransportRequest&, std::size_t) {
    return TransportResponse{200,
                             "{\"resultCode\":0,\"object\":[{\"value\":[" + row + "," + row + "]}]}",
                             {}};
  };
  CHECK(store.query(ExternalQuery{}).events.size() == 2);

  transport->handler = [](const TransportRequest&, std::size_t) {
    return TransportResponse{200, "{\"resultCode\":1,\"msg\":\"script failed\",\"object\":[]}", {}};
  };
  CHECK(store.query(ExternalQuery{}).status == StoreStatus::TransportError);
  transport->handler = [](const TransportRequest&, std::size_t) {
    return TransportResponse{200, "{bad json", {}};
  };
  CHECK(store.query(ExternalQuery{}).status == StoreStatus::InvalidResponse);

  const auto request_count = transport->requests.size();
  query.limit = 0;
  CHECK(store.query(query).ok());
  CHECK(store.insert(std::span<const MarketEvent>{}).ok());
  CHECK(transport->requests.size() == request_count);

  ExternalStoreConfig invalid = config;
  invalid.table = "events;drop";
  DolphinDbStore invalid_store(invalid, transport);
  CHECK(invalid_store.insert(events).status == StoreStatus::InvalidRequest);
  DolphinDbStore unavailable(ExternalStoreConfig{}, transport);
  CHECK(unavailable.insert(events).status == StoreStatus::Unavailable);
  CHECK(unavailable.query(ExternalQuery{}).status == StoreStatus::Unavailable);
}

}  // namespace

int main() {
  const std::vector<std::pair<const char*, void (*)()>> tests{
      {"hot cache ranges and latest", test_hot_cache_ranges_and_latest},
      {"hot cache retention catch-up and bounds", test_hot_cache_retention_catch_up_and_bounds},
      {"hot cache no steady-state allocation", test_hot_cache_has_no_steady_state_allocation},
      {"normalized hash and field comparison", test_normalized_hash_and_field_comparison},
      {"recovery snapshot increment and filters", test_recovery_snapshot_increment_and_filters},
      {"recovery empty damage and ACK bounds", test_recovery_empty_damage_and_ack_bounds},
      {"ClickHouse batch query and errors", test_clickhouse_batch_query_and_errors},
      {"DolphinDB batch query and errors", test_dolphindb_batch_query_and_errors},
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
  std::cout << "storage_layer_tests: "
            << (tests.size() - static_cast<std::size_t>(failures)) << "/" << tests.size()
            << " passed\n";
  return failures == 0 ? 0 : 1;
}
