#include "market/ingest/custom_protocol.h"
#include "market/spsc_queue.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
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
std::atomic<std::uint64_t> global_new_bytes{0};

void* allocate(std::size_t size) {
  global_new_calls.fetch_add(1, std::memory_order_relaxed);
  global_new_bytes.fetch_add(size, std::memory_order_relaxed);
  if (void* memory = std::malloc(size)) {
    return memory;
  }
  throw std::bad_alloc();
}

void* allocate_aligned(std::size_t size, std::size_t alignment) {
  global_new_calls.fetch_add(1, std::memory_order_relaxed);
  global_new_bytes.fetch_add(size, std::memory_order_relaxed);
  void* memory = nullptr;
  const std::size_t effective_alignment = std::max(alignment, sizeof(void*));
  if (::posix_memalign(&memory, effective_alignment, size) == 0) {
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
void operator delete(void* memory, std::size_t, std::align_val_t) noexcept {
  release(memory);
}
void operator delete[](void* memory, std::size_t, std::align_val_t) noexcept {
  release(memory);
}

namespace {

class TestFailure : public std::runtime_error {
 public:
  explicit TestFailure(const std::string& message) : std::runtime_error(message) {}
};

#define CHECK(condition)                                                          \
  do {                                                                            \
    if (!(condition)) {                                                           \
      throw TestFailure(std::string(__FILE__) + ":" + std::to_string(__LINE__) + \
                        ": CHECK failed: " #condition);                           \
    }                                                                             \
  } while (false)

struct AllocationCount {
  std::uint64_t new_calls;
  std::uint64_t delete_calls;
};

AllocationCount allocation_count() {
  return {global_new_calls.load(std::memory_order_relaxed),
          global_delete_calls.load(std::memory_order_relaxed)};
}

md::MarketEvent make_trade(std::uint64_t sequence) {
  md::MarketEvent event{};
  event.kind = md::EventKind::Trade;
  event.instrument_id = 600000;
  event.price_scale = 10000;
  event.quantity_scale = 100;
  event.side = md::Side::Buy;
  event.trade_price = 123450 + static_cast<std::int64_t>(sequence % 10);
  event.trade_quantity = 3200;
  event.order_reference = 998877 + sequence;
  event.bid_order_reference = 111;
  event.ask_order_reference = 222;
  event.exchange_time_ns = 1700000000123456789LL;
  event.send_mono_ns = static_cast<std::int64_t>(sequence);
  return event;
}

void decode_frame(md::custom::CustomDecoder& decoder, const std::uint8_t* frame,
                  std::uint64_t& decoded_count, std::uint64_t& checksum) {
  constexpr std::array<std::size_t, 4> kChunks{1, 7, 23, 65};
  std::size_t offset = 0;
  for (const std::size_t size : kChunks) {
    decoder.feed(frame + offset, size, [&](const md::custom::DecodedFrame& decoded) {
      CHECK(decoded.status == md::custom::DecodeStatus::Ok);
      CHECK(decoded.frame.type == md::custom::MessageType::Trade);
      const md::MarketEvent normalized = decoded.frame.event;
      CHECK(normalized.kind == md::EventKind::Trade);
      CHECK(normalized.continuity == md::Continuity::Strict);
      CHECK(normalized.instrument_id == 600000);
      checksum ^= static_cast<std::uint64_t>(normalized.trade_price) ^
                  static_cast<std::uint64_t>(normalized.trade_quantity) ^
                  normalized.order_reference;
      ++decoded_count;
    });
    offset += size;
  }
}

void test_custom_decode_has_no_steady_state_allocation() {
  constexpr std::size_t kWarmupFrames = 4096;
  constexpr std::size_t kMeasuredFrames = 100000;
  constexpr std::size_t kTotalFrames = kWarmupFrames + kMeasuredFrames;
  std::vector<std::uint8_t> stream(kTotalFrames * md::custom::kTradeFrameSize);
  md::custom::CustomEncoder encoder(17);
  for (std::size_t index = 0; index < kTotalFrames; ++index) {
    const auto frame = encoder.encode_trade(make_trade(index + 1));
    CHECK(frame.size() == md::custom::kTradeFrameSize);
    std::memcpy(stream.data() + index * frame.size(), frame.data(), frame.size());
  }

  md::custom::CustomDecoder decoder;
  std::uint64_t decoded_count = 0;
  std::uint64_t checksum = 0;
  for (std::size_t index = 0; index < kWarmupFrames; ++index) {
    decode_frame(decoder,
                 stream.data() + index * md::custom::kTradeFrameSize,
                 decoded_count, checksum);
  }
  CHECK(decoded_count == kWarmupFrames);
  CHECK(decoder.buffered_bytes() == 0);

  // reset() is allowed to clear the vector and sequence map. Re-prime only the
  // map entry; any vector shrink would show up as a new call below.
  decoder.reset();
  decoder.set_expected_sequence(17, 1);
  decoded_count = 0;
  checksum = 0;
  const AllocationCount before = allocation_count();
  const std::uint64_t before_bytes =
      global_new_bytes.load(std::memory_order_relaxed);
  for (std::size_t index = 0; index < kMeasuredFrames; ++index) {
    decode_frame(decoder,
                 stream.data() + index * md::custom::kTradeFrameSize,
                 decoded_count, checksum);
  }
  const AllocationCount after = allocation_count();
  std::cout << "custom_decode observed_new_calls="
            << (after.new_calls - before.new_calls)
            << " observed_delete_calls="
            << (after.delete_calls - before.delete_calls)
            << " observed_new_bytes="
            << (global_new_bytes.load(std::memory_order_relaxed) - before_bytes)
            << '\n';
  CHECK(after.new_calls == before.new_calls);
  CHECK(after.delete_calls == before.delete_calls);
  CHECK(decoded_count == kMeasuredFrames);
  CHECK(decoder.buffered_bytes() == 0);
  CHECK(decoder.stats().decoded_frames == kMeasuredFrames);
  CHECK(decoder.stats().trade_frames == kMeasuredFrames);
  CHECK(decoder.stats().duplicate_frames == 0);
  CHECK(decoder.stats().gap_frames == 0);
  CHECK(decoder.stats().invalid_crc == 0);
  CHECK(decoder.stats().invalid_field == 0);
  std::cout << "custom_decode measured_new_calls="
            << (after.new_calls - before.new_calls)
            << " measured_delete_calls="
            << (after.delete_calls - before.delete_calls) << '\n';
}

bool wait_for(const std::atomic<std::size_t>& value, std::size_t target,
              const std::atomic<bool>& abort,
              std::chrono::steady_clock::time_point deadline) {
  while (value.load(std::memory_order_acquire) != target) {
    if (abort.load(std::memory_order_acquire) ||
        std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::yield();
  }
  return true;
}

void test_spsc_has_no_steady_state_allocation_and_tracks_high_watermark() {
  constexpr std::size_t kCapacity = 1024;
  constexpr std::uint64_t kWarmupMessages = 100000;
  constexpr std::uint64_t kMeasuredMessages = 1000000;
  md::SpscQueue<std::uint64_t> queue(kCapacity);

  for (std::uint64_t value = 0; value < kCapacity; ++value) {
    CHECK(queue.try_push(value));
  }
  CHECK(!queue.try_push(kCapacity));
  CHECK(queue.size() == kCapacity);
  CHECK(queue.high_watermark() == kCapacity);
  for (std::uint64_t value = 0; value < kCapacity; ++value) {
    std::uint64_t popped = 0;
    CHECK(queue.try_pop(popped));
    CHECK(popped == value);
  }
  CHECK(queue.empty());

  const auto cross_thread_exchange = [&](std::uint64_t count) {
    std::atomic<bool> start{false};
    std::atomic<bool> abort{false};
    std::atomic<bool> ordered{true};
    std::atomic<std::size_t> ready{0};
    std::atomic<std::size_t> done{0};
    std::thread producer([&] {
      ready.fetch_add(1, std::memory_order_release);
      while (!start.load(std::memory_order_acquire) &&
             !abort.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (std::uint64_t value = 0;
           value < count && !abort.load(std::memory_order_acquire);) {
        if (queue.try_push(value)) {
          ++value;
        } else {
          std::this_thread::yield();
        }
      }
      done.fetch_add(1, std::memory_order_release);
    });
    std::thread consumer([&] {
      ready.fetch_add(1, std::memory_order_release);
      while (!start.load(std::memory_order_acquire) &&
             !abort.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      for (std::uint64_t expected = 0;
           expected < count && !abort.load(std::memory_order_acquire);) {
        std::uint64_t value = 0;
        if (queue.try_pop(value)) {
          if (value != expected) {
            ordered.store(false, std::memory_order_relaxed);
          }
          ++expected;
        } else {
          std::this_thread::yield();
        }
      }
      done.fetch_add(1, std::memory_order_release);
    });
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(30);
    const bool became_ready = wait_for(ready, 2, abort, deadline);
    if (became_ready) {
      start.store(true, std::memory_order_release);
    } else {
      abort.store(true, std::memory_order_release);
      start.store(true, std::memory_order_release);
    }
    const bool completed = became_ready && wait_for(done, 2, abort, deadline);
    if (!completed) {
      abort.store(true, std::memory_order_release);
    }
    producer.join();
    consumer.join();
    CHECK(completed);
    CHECK(ordered.load(std::memory_order_relaxed));
    CHECK(queue.empty());
  };

  cross_thread_exchange(kWarmupMessages);

  // Thread and closure storage is allocated before the observation window.
  std::atomic<bool> start{false};
  std::atomic<bool> abort{false};
  std::atomic<bool> ordered{true};
  std::atomic<std::size_t> ready{0};
  std::atomic<std::size_t> done{0};
  std::atomic<bool> allow_exit{false};
  std::thread producer([&] {
    ready.fetch_add(1, std::memory_order_release);
    while (!start.load(std::memory_order_acquire) &&
           !abort.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    for (std::uint64_t value = 0;
         value < kMeasuredMessages && !abort.load(std::memory_order_acquire);) {
      if (queue.try_push(value)) {
        ++value;
      } else {
        std::this_thread::yield();
      }
    }
    done.fetch_add(1, std::memory_order_release);
    while (!allow_exit.load(std::memory_order_acquire) &&
           !abort.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
  });
  std::thread consumer([&] {
    ready.fetch_add(1, std::memory_order_release);
    while (!start.load(std::memory_order_acquire) &&
           !abort.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    for (std::uint64_t expected = 0;
         expected < kMeasuredMessages && !abort.load(std::memory_order_acquire);) {
      std::uint64_t value = 0;
      if (queue.try_pop(value)) {
        if (value != expected) {
          ordered.store(false, std::memory_order_relaxed);
        }
        ++expected;
      } else {
        std::this_thread::yield();
      }
    }
    done.fetch_add(1, std::memory_order_release);
    while (!allow_exit.load(std::memory_order_acquire) &&
           !abort.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
  });

  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::seconds(30);
  AllocationCount before{};
  AllocationCount after{};
  bool completed = wait_for(ready, 2, abort, deadline);
  if (completed) {
    before = allocation_count();
    start.store(true, std::memory_order_release);
    completed = wait_for(done, 2, abort, deadline);
    after = allocation_count();
  }
  if (!completed) {
    abort.store(true, std::memory_order_release);
  }
  start.store(true, std::memory_order_release);
  allow_exit.store(true, std::memory_order_release);
  producer.join();
  consumer.join();
  CHECK(completed);
  CHECK(ordered.load(std::memory_order_relaxed));
  CHECK(queue.empty());
  CHECK(queue.high_watermark() == kCapacity);
  CHECK(after.new_calls == before.new_calls);
  CHECK(after.delete_calls == before.delete_calls);
  std::cout << "spsc measured_new_calls=" << (after.new_calls - before.new_calls)
            << " measured_delete_calls="
            << (after.delete_calls - before.delete_calls)
            << " high_watermark=" << queue.high_watermark()
            << " capacity=" << queue.capacity() << '\n';
}

}  // namespace

int main() {
  const std::vector<std::pair<const char*, void (*)()>> tests{
      {"custom_decode_no_steady_state_allocation",
       test_custom_decode_has_no_steady_state_allocation},
      {"spsc_no_steady_state_allocation_and_high_watermark",
       test_spsc_has_no_steady_state_allocation_and_tracks_high_watermark},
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
  std::cout << "hot_path_tests: "
            << (tests.size() - static_cast<std::size_t>(failures)) << "/"
            << tests.size() << " passed\n";
  return failures == 0 ? 0 : 1;
}
