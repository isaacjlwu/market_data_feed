#include "market/distribution/dispatcher.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <new>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

std::atomic<std::uint64_t> global_new_calls{0};
std::atomic<std::uint64_t> global_delete_calls{0};

void* allocate(std::size_t size) {
  global_new_calls.fetch_add(1, std::memory_order_relaxed);
  if (void* memory = std::malloc(size)) {
    return memory;
  }
  throw std::bad_alloc();
}

void* allocate_aligned(std::size_t size, std::size_t alignment) {
  global_new_calls.fetch_add(1, std::memory_order_relaxed);
  void* memory = nullptr;
  if (::posix_memalign(&memory, std::max(alignment, sizeof(void*)), size) == 0) {
    return memory;
  }
  throw std::bad_alloc();
}

void release(void* memory) noexcept {
  if (memory != nullptr) {
    global_delete_calls.fetch_add(1, std::memory_order_relaxed);
    std::free(memory);
  }
}

}  // namespace

void* operator new(std::size_t size) { return allocate(size); }
void* operator new[](std::size_t size) { return allocate(size); }
void* operator new(std::size_t size, std::align_val_t alignment) {
  return allocate_aligned(size, static_cast<std::size_t>(alignment));
}
void* operator new[](std::size_t size, std::align_val_t alignment) {
  return allocate_aligned(size, static_cast<std::size_t>(alignment));
}
void operator delete(void* memory) noexcept { release(memory); }
void operator delete[](void* memory) noexcept { release(memory); }
void operator delete(void* memory, std::size_t) noexcept { release(memory); }
void operator delete[](void* memory, std::size_t) noexcept { release(memory); }
void operator delete(void* memory, std::align_val_t) noexcept { release(memory); }
void operator delete[](void* memory, std::align_val_t) noexcept { release(memory); }
void operator delete(void* memory, std::size_t, std::align_val_t) noexcept { release(memory); }
void operator delete[](void* memory, std::size_t, std::align_val_t) noexcept { release(memory); }

namespace {

using md::EventKind;
using md::MarketEvent;
using md::distribution::ConsumeStatus;
using md::distribution::LowLatencyDispatcher;
using md::distribution::MessageDescriptor;
using md::distribution::MessageStore;
using md::distribution::OverwriteSpsc;
using md::distribution::RouteDefinition;
using md::distribution::RouteReader;
using md::distribution::RouteSubscription;
using md::distribution::RouteTable;
using md::distribution::SubscriberMask;

class TestFailure : public std::runtime_error {
 public:
  explicit TestFailure(const std::string& message) : std::runtime_error(message) {}
};

#define CHECK(condition)                                                          \
  do {                                                                            \
    if (!(condition)) {                                                           \
      throw TestFailure(std::string(__FILE__) + ":" + std::to_string(__LINE__) + \
                        ": CHECK failed: " #condition);                          \
    }                                                                             \
  } while (false)

MarketEvent make_event(std::uint64_t sequence, std::uint32_t instrument = 1,
                       EventKind kind = EventKind::Trade, std::uint16_t source = 10) {
  MarketEvent event{};
  event.kind = kind;
  event.source_id = source;
  event.instrument_id = instrument;
  event.local_sequence = sequence;
  event.trade_price = static_cast<std::int64_t>(sequence * 17 + 3);
  event.trade_quantity = static_cast<std::int64_t>(sequence * 31 + 7);
  event.order_reference = sequence * 47 + 11;
  return event;
}

MessageDescriptor descriptor(std::uint64_t sequence) {
  return {sequence, sequence + 1,
          static_cast<std::uint32_t>(sequence % 8), 0};
}

RouteDefinition single_instrument_route(std::uint32_t instrument) {
  RouteDefinition definition;
  definition.limits.max_instrument_id = 16;
  definition.limits.max_source_id = 255;
  definition.subscriptions.emplace_back();
  definition.subscriptions[0].all_market = false;
  definition.subscriptions[0].instruments = {instrument};
  return definition;
}

void check_coherent(const MarketEvent& event) {
  CHECK(event.trade_price == static_cast<std::int64_t>(event.local_sequence * 17 + 3));
  CHECK(event.trade_quantity == static_cast<std::int64_t>(event.local_sequence * 31 + 7));
  CHECK(event.order_reference == event.local_sequence * 47 + 11);
}

void test_timestamp_detection_and_calibration() {
  const auto info = md::distribution::detect_tsc();
  CHECK(info.usable == (info.rdtscp_supported && info.invariant_tsc));
  if (info.usable) {
    const std::uint64_t first = md::distribution::rdtscp();
    const std::uint64_t second = md::distribution::rdtscp();
    CHECK(second >= first);
    const auto calibration =
        md::distribution::calibrate_tsc(std::chrono::milliseconds{1});
    CHECK(calibration.valid);
    CHECK(calibration.nanoseconds_per_tick > 0.0);
    md::distribution::TimestampSource clock(calibration);
    CHECK(clock.using_tsc());
    CHECK(clock.now_ns() > 0);
  } else {
    CHECK(!md::distribution::calibrate_tsc().valid);
  }
  md::distribution::TimestampSource fallback(md::distribution::TscCalibration{});
  CHECK(!fallback.using_tsc());
  CHECK(fallback.now_ns() > 0);
}

void test_message_store_generation_validation() {
  MessageStore store(2);
  MarketEvent output{};
  const MessageDescriptor first = store.publish(make_event(1));
  const MessageDescriptor second = store.publish(make_event(2));
  CHECK(first.sequence == 1 && first.slot_offset == 0 && first.generation == 1);
  CHECK(second.sequence == 2 && second.slot_offset == 1 && second.generation == 1);
  CHECK(store.validate(first));
  CHECK(store.read(first, output));
  CHECK(output.local_sequence == 1);
  check_coherent(output);

  const MessageDescriptor third = store.publish(make_event(3));
  CHECK(third.slot_offset == first.slot_offset);
  CHECK(third.generation == first.generation + 1);
  CHECK(!store.validate(first));
  output.local_sequence = 999;
  CHECK(!store.read(first, output));
  CHECK(output.local_sequence == 999);
  CHECK(store.read(third, output));
  CHECK(output.local_sequence == 3);
  check_coherent(output);

  MessageDescriptor invalid = third;
  invalid.slot_offset = 2;
  CHECK(!store.validate(invalid));
  invalid = third;
  ++invalid.sequence;
  CHECK(!store.read(invalid, output));
}

void test_message_store_concurrent_overwrite() {
  constexpr std::uint64_t kCount = 30000;
  MessageStore store(1);
  std::atomic<std::uint64_t> latest{0};
  std::atomic<bool> done{false};
  std::atomic<bool> coherent{true};
  std::atomic<std::uint64_t> reads{0};
  std::thread reader([&] {
    MarketEvent event{};
    while (!done.load(std::memory_order_acquire) ||
           reads.load(std::memory_order_relaxed) == 0) {
      const std::uint64_t sequence = latest.load(std::memory_order_acquire);
      const MessageDescriptor current{sequence, sequence, 0, 0};
      if (store.read(current, event)) {
        if (event.trade_price != static_cast<std::int64_t>(event.local_sequence * 17 + 3) ||
            event.trade_quantity != static_cast<std::int64_t>(event.local_sequence * 31 + 7) ||
            event.order_reference != event.local_sequence * 47 + 11) {
          coherent.store(false, std::memory_order_relaxed);
        }
        reads.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  for (std::uint64_t sequence = 1; sequence <= kCount; ++sequence) {
    latest.store(store.publish(make_event(sequence)).sequence, std::memory_order_release);
  }
  done.store(true, std::memory_order_release);
  reader.join();
  CHECK(coherent.load(std::memory_order_relaxed));
  CHECK(reads.load(std::memory_order_relaxed) != 0);
  MarketEvent final_event{};
  const std::uint64_t final_sequence = latest.load(std::memory_order_acquire);
  CHECK(store.read({final_sequence, final_sequence, 0, 0}, final_event));
  CHECK(final_event.local_sequence == kCount);
}

void test_overwrite_spsc_gap_and_counters() {
  bool rejected = false;
  try {
    OverwriteSpsc invalid(3);
  } catch (const std::invalid_argument&) {
    rejected = true;
  }
  CHECK(rejected);

  OverwriteSpsc queue(2);
  CHECK(!queue.push(descriptor(1)).overwritten);
  CHECK(!queue.push(descriptor(2)).overwritten);
  CHECK(queue.push(descriptor(3)).overwritten);
  CHECK(queue.size() == 2);

  auto result = queue.pop();
  CHECK(result.available && result.skipped == 1 && result.gap());
  CHECK(result.descriptor.sequence == 2);
  result = queue.pop();
  CHECK(result.available && result.skipped == 0);
  CHECK(result.descriptor.sequence == 3);
  CHECK(!queue.pop().available);
  CHECK(queue.empty());

  const auto stats = queue.stats();
  CHECK(stats.published == 3 && stats.popped == 2);
  CHECK(stats.overruns == 1 && stats.dropped == 1);
  CHECK(stats.gaps == 1 && stats.gap_dropped == 1);
}

void test_overwrite_spsc_concurrent() {
  constexpr std::uint64_t kCount = 100000;
  OverwriteSpsc queue(64);
  std::atomic<bool> done{false};
  std::thread producer([&] {
    for (std::uint64_t sequence = 1; sequence <= kCount; ++sequence) {
      queue.push(descriptor(sequence));
    }
    done.store(true, std::memory_order_release);
  });

  while (queue.stats().dropped == 0 && !done.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::uint64_t received = 0;
  std::uint64_t skipped = 0;
  std::uint64_t previous = 0;
  bool ordered = true;
  while (!done.load(std::memory_order_acquire) || !queue.empty()) {
    const auto result = queue.pop();
    if (!result.available) {
      std::this_thread::yield();
      continue;
    }
    ordered = ordered && result.descriptor.sequence > previous;
    previous = result.descriptor.sequence;
    skipped += result.skipped;
    ++received;
  }
  producer.join();
  const auto stats = queue.stats();
  CHECK(ordered);
  CHECK(received + skipped == kCount);
  CHECK(stats.popped == received);
  CHECK(stats.gap_dropped == skipped);
  // Producer drops are acknowledged at push time; an in-flight reader may still
  // finish a descriptor after the producer accounted its overwrite.
  CHECK(stats.dropped >= skipped);
  CHECK(stats.overruns == stats.dropped);
  CHECK(stats.published == kCount);
}

void test_route_table_matching() {
  RouteDefinition definition;
  definition.limits.max_instrument_id = 20;
  definition.limits.max_sector_id = 3;
  definition.limits.max_source_id = 255;
  definition.instrument_sectors = {{1, 1}, {2, 2}, {7, 3}};
  definition.subscriptions.resize(4);

  auto& explicit_trade = definition.subscriptions[1];
  explicit_trade.all_market = false;
  explicit_trade.instruments = {7};
  explicit_trade.event_mask = md::distribution::event_kind_bit(EventKind::Trade);
  explicit_trade.all_sources = false;
  explicit_trade.allowed_sources = {10};

  auto& sector_quote = definition.subscriptions[2];
  sector_quote.all_market = false;
  sector_quote.sectors = {1};
  sector_quote.event_mask = md::distribution::event_kind_bit(EventKind::Quote);
  sector_quote.all_sources = false;
  sector_quote.allowed_sources = {11};

  auto& empty = definition.subscriptions[3];
  empty.all_market = false;

  RouteTable table(definition);
  CHECK(table.subscriber_count() == 4);
  CHECK(table.route(7, EventKind::Trade) == SubscriberMask{0b0011});
  CHECK(table.matches(7, EventKind::Trade, 10) == SubscriberMask{0b0011});
  CHECK(table.matches(7, EventKind::Trade, 11) == SubscriberMask{0b0001});
  CHECK(table.matches(1, EventKind::Quote, 11) == SubscriberMask{0b0101});
  CHECK(table.matches(1, EventKind::Quote, 10) == SubscriberMask{0b0001});
  CHECK(table.matches(1, EventKind::Trade, 10) == SubscriberMask{0b0001});
  CHECK(table.matches(2, EventKind::Trade, 10) == SubscriberMask{0b0001});
  CHECK(table.matches(20, EventKind::Heartbeat, 200) == SubscriberMask{0b0001});
  CHECK(table.matches(21, EventKind::Trade, 10) == 0);
  CHECK(table.matches(1, static_cast<EventKind>(99), 10) == 0);
}

void test_hot_route_update_waits_for_old_epoch() {
  md::distribution::HotRouteTable table(single_instrument_route(1), 2);
  const auto first_token = table.register_hot_thread();
  const auto second_token = table.register_hot_thread();
  {
    RouteReader reader = table.reader(second_token);
    CHECK(reader.matches(1, EventKind::Trade, 10) == 1);
    CHECK(reader.matches(2, EventKind::Trade, 10) == 0);
  }

  RouteReader old_reader = table.reader(first_token);
  CHECK(old_reader.matches(1, EventKind::Trade, 10) == 1);
  table.update(single_instrument_route(2));
  CHECK(table.epoch() == 1);
  {
    RouteReader current = table.reader(second_token);
    CHECK(current.matches(1, EventKind::Trade, 10) == 0);
    CHECK(current.matches(2, EventKind::Trade, 10) == 1);
  }

  std::atomic<bool> started{false};
  std::atomic<bool> completed{false};
  std::thread updater([&] {
    started.store(true, std::memory_order_release);
    table.update(single_instrument_route(3));
    completed.store(true, std::memory_order_release);
  });
  while (!started.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds{10});
  CHECK(!completed.load(std::memory_order_acquire));
  old_reader.reset();
  updater.join();
  CHECK(completed.load(std::memory_order_acquire));
  CHECK(table.epoch() == 2);
  RouteReader current = table.reader(first_token);
  CHECK(current.matches(2, EventKind::Trade, 10) == 0);
  CHECK(current.matches(3, EventKind::Trade, 10) == 1);
}

void test_hot_route_concurrent_readers_and_updates() {
  constexpr int kUpdates = 300;
  md::distribution::HotRouteTable table(single_instrument_route(0), 2);
  const auto first_token = table.register_hot_thread();
  const auto second_token = table.register_hot_thread();
  std::atomic<bool> stop{false};
  std::atomic<bool> valid{true};
  std::atomic<std::uint64_t> reads{0};
  const auto consume_routes = [&](md::distribution::HotThreadToken token) {
    while (!stop.load(std::memory_order_acquire)) {
      RouteReader reader = table.reader(token);
      const bool zero = reader.matches(0, EventKind::Trade, 10) == 1;
      const bool one = reader.matches(1, EventKind::Trade, 10) == 1;
      if (zero == one) {
        valid.store(false, std::memory_order_relaxed);
        return;
      }
      reads.fetch_add(1, std::memory_order_relaxed);
    }
  };
  std::thread first(consume_routes, first_token);
  std::thread second(consume_routes, second_token);
  for (int update = 1; update <= kUpdates; ++update) {
    table.update(single_instrument_route(static_cast<std::uint32_t>(update & 1)));
  }
  stop.store(true, std::memory_order_release);
  first.join();
  second.join();
  CHECK(valid.load(std::memory_order_relaxed));
  CHECK(reads.load(std::memory_order_relaxed) != 0);
  CHECK(table.epoch() == kUpdates);
}

void test_dispatcher_routing_and_update() {
  RouteDefinition routes;
  routes.limits.max_instrument_id = 16;
  routes.limits.max_sector_id = 5;
  routes.limits.max_source_id = 32;
  routes.instrument_sectors = {{2, 5}};
  routes.subscriptions.resize(3);
  routes.subscriptions[1].all_market = false;
  routes.subscriptions[1].instruments = {1};
  routes.subscriptions[1].event_mask = md::distribution::event_kind_bit(EventKind::Trade);
  routes.subscriptions[1].all_sources = false;
  routes.subscriptions[1].allowed_sources = {10};
  routes.subscriptions[2].all_market = false;
  routes.subscriptions[2].sectors = {5};
  routes.subscriptions[2].event_mask = md::distribution::event_kind_bit(EventKind::Quote);
  routes.subscriptions[2].all_sources = false;
  routes.subscriptions[2].allowed_sources = {11};

  LowLatencyDispatcher dispatcher(routes, {128, 8});
  auto published = dispatcher.publish(make_event(1, 1, EventKind::Trade, 10));
  CHECK(published.matched == 2 && published.enqueued == 2);
  MarketEvent event{};
  auto consumed = dispatcher.consume(0, event);
  CHECK(consumed.status == ConsumeStatus::Ready);
  CHECK(event.local_sequence == 1);
  CHECK(event.dispatch_time_ns > 0 && event.consume_time_ns >= event.dispatch_time_ns);
  CHECK(dispatcher.consume(1, event).status == ConsumeStatus::Ready);
  CHECK(dispatcher.consume(2, event).status == ConsumeStatus::Empty);

  published = dispatcher.publish(make_event(2, 2, EventKind::Quote, 11));
  CHECK(published.matched == 2);
  CHECK(dispatcher.consume(0, event).status == ConsumeStatus::Ready);
  CHECK(dispatcher.consume(2, event).status == ConsumeStatus::Ready);
  published = dispatcher.publish(make_event(3, 1, EventKind::Trade, 11));
  CHECK(published.matched == 1);
  CHECK(dispatcher.consume(0, event).status == ConsumeStatus::Ready);
  CHECK(dispatcher.consume(1, event).status == ConsumeStatus::Empty);

  RouteDefinition updated;
  updated.limits = routes.limits;
  updated.subscriptions.resize(3);
  updated.subscriptions[0].all_market = false;
  updated.subscriptions[1].all_market = false;
  updated.subscriptions[2].all_market = false;
  updated.subscriptions[2].instruments = {9};
  dispatcher.update_routes(updated);
  CHECK(dispatcher.publish(make_event(4, 1)).matched == 0);
  published = dispatcher.publish(make_event(5, 9));
  CHECK(published.matched == 1 && published.enqueued == 1);
  CHECK(dispatcher.consume(2, event).status == ConsumeStatus::Ready);
  CHECK(event.local_sequence == 5);
}

void test_slow_consumer_is_isolated() {
  constexpr std::uint64_t kCount = 2048;
  constexpr std::size_t kCapacity = 8;
  RouteDefinition routes;
  routes.limits.max_instrument_id = 4;
  routes.subscriptions.resize(2);
  LowLatencyDispatcher dispatcher(routes, {4096, kCapacity});

  std::atomic<bool> consumer_ok{true};
  std::thread fast_consumer([&] {
    MarketEvent event{};
    for (std::uint64_t expected = 1; expected <= kCount;) {
      const auto result = dispatcher.consume(1, event);
      if (result.status == ConsumeStatus::Empty) {
        std::this_thread::yield();
        continue;
      }
      if (result.status != ConsumeStatus::Ready || result.skipped != 0 ||
          event.local_sequence != expected) {
        consumer_ok.store(false, std::memory_order_relaxed);
        return;
      }
      ++expected;
    }
  });

  for (std::uint64_t sequence = 1; sequence <= kCount; ++sequence) {
    while (dispatcher.consumer_stats(1).pending >= kCapacity / 2) {
      std::this_thread::yield();
    }
    dispatcher.publish(make_event(sequence));
  }
  fast_consumer.join();
  CHECK(consumer_ok.load(std::memory_order_relaxed));

  const auto fast = dispatcher.consumer_stats(1);
  const auto slow_before = dispatcher.consumer_stats(0);
  CHECK(fast.consumed == kCount && fast.dropped == 0 && fast.stale == 0);
  CHECK(slow_before.dropped == kCount - kCapacity);
  CHECK(slow_before.pending == kCapacity);

  MarketEvent event{};
  auto first = dispatcher.consume(0, event);
  CHECK(first.status == ConsumeStatus::Ready);
  CHECK(first.skipped == kCount - kCapacity);
  CHECK(event.local_sequence == kCount - kCapacity + 1);
  std::uint64_t consumed = 1;
  while (dispatcher.consume(0, event).status != ConsumeStatus::Empty) {
    ++consumed;
  }
  CHECK(consumed == kCapacity);
  const auto slow_after = dispatcher.consumer_stats(0);
  CHECK(slow_after.consumed == kCapacity);
  CHECK(slow_after.gap_dropped == kCount - kCapacity);
  const auto global = dispatcher.stats();
  CHECK(global.published == kCount);
  CHECK(global.matched == 2 * kCount && global.enqueued == 2 * kCount);
  CHECK(global.overwritten == kCount - kCapacity);
}

void test_publish_and_consume_have_no_steady_state_allocation() {
  RouteDefinition routes;
  routes.limits.max_instrument_id = 4;
  routes.limits.max_source_id = 32;
  routes.subscriptions.resize(2);
  LowLatencyDispatcher dispatcher(routes, {64, 8});
  MarketEvent event{};
  dispatcher.publish(make_event(1));
  dispatcher.consume(0, event);
  dispatcher.consume(1, event);

  const std::uint64_t new_before = global_new_calls.load(std::memory_order_relaxed);
  const std::uint64_t delete_before = global_delete_calls.load(std::memory_order_relaxed);
  bool valid = true;
  for (std::uint64_t sequence = 2; sequence < 2002; ++sequence) {
    const auto published = dispatcher.publish(make_event(sequence));
    valid = valid && published.matched == 2 && published.enqueued == 2;
    const auto first = dispatcher.consume(0, event);
    valid = valid && first.status == ConsumeStatus::Ready && event.local_sequence == sequence;
    const auto second = dispatcher.consume(1, event);
    valid = valid && second.status == ConsumeStatus::Ready && event.local_sequence == sequence;
  }
  const std::uint64_t new_after = global_new_calls.load(std::memory_order_relaxed);
  const std::uint64_t delete_after = global_delete_calls.load(std::memory_order_relaxed);
  std::cout << "distribution publish/consume new_calls=" << (new_after - new_before)
            << " delete_calls=" << (delete_after - delete_before) << '\n';
  CHECK(valid);
  CHECK(new_after == new_before);
  CHECK(delete_after == delete_before);
}

}  // namespace

int main() {
  const std::vector<std::pair<const char*, void (*)()>> tests{
      {"timestamp_detection_and_calibration", test_timestamp_detection_and_calibration},
      {"message_store_generation_validation", test_message_store_generation_validation},
      {"message_store_concurrent_overwrite", test_message_store_concurrent_overwrite},
      {"overwrite_spsc_gap_and_counters", test_overwrite_spsc_gap_and_counters},
      {"overwrite_spsc_concurrent", test_overwrite_spsc_concurrent},
      {"route_table_matching", test_route_table_matching},
      {"hot_route_update_waits_for_old_epoch", test_hot_route_update_waits_for_old_epoch},
      {"hot_route_concurrent_readers_and_updates", test_hot_route_concurrent_readers_and_updates},
      {"dispatcher_routing_and_update", test_dispatcher_routing_and_update},
      {"slow_consumer_is_isolated", test_slow_consumer_is_isolated},
      {"no_steady_state_allocation", test_publish_and_consume_have_no_steady_state_allocation},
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
  std::cout << "distribution_core_tests: "
            << (tests.size() - static_cast<std::size_t>(failures)) << "/" << tests.size()
            << " passed\n";
  return failures == 0 ? 0 : 1;
}
