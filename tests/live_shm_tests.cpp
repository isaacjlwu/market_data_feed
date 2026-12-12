#include "market/live/protocol.h"
#include "market/live/shm_spsc.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <utility>

namespace {

#define CHECK(condition)                                                                \
  do {                                                                                  \
    if (!(condition)) {                                                                 \
      throw std::runtime_error(std::string(__FILE__) + ":" +                         \
                               std::to_string(__LINE__) + ": CHECK failed: " #condition); \
    }                                                                                   \
  } while (false)

class QueueCleanup {
 public:
  explicit QueueCleanup(std::string name) : name_(std::move(name)) {
    live::ShmWriter<live::NormalizedTick>::unlink(name_);
  }
  ~QueueCleanup() { live::ShmWriter<live::NormalizedTick>::unlink(name_); }

 private:
  std::string name_;
};

live::NormalizedTick make_tick(std::uint64_t id) {
  live::NormalizedTick tick;
  tick.tick_id = id;
  tick.instrument_sequence = id + 100;
  tick.callback_mono_ns = static_cast<std::int64_t>(id + 200);
  tick.published_mono_ns = static_cast<std::int64_t>(id + 300);
  tick.last_price = static_cast<double>(id) + 0.25;
  tick.volume = static_cast<std::int64_t>(id * 10);
  return tick;
}

void check_pop(live::ShmReader<live::NormalizedTick>& reader, std::uint64_t expected) {
  live::NormalizedTick tick;
  CHECK(reader.try_pop(tick));
  CHECK(tick.tick_id == expected);
  CHECK(tick.instrument_sequence == expected + 100);
  CHECK(tick.callback_mono_ns == static_cast<std::int64_t>(expected + 200));
  CHECK(tick.published_mono_ns == static_cast<std::int64_t>(expected + 300));
  CHECK(tick.last_price == static_cast<double>(expected) + 0.25);
  CHECK(tick.volume == static_cast<std::int64_t>(expected * 10));
}

void test_public_shm_spsc() {
  const std::string name = "/quant_live_shm_tests_" + std::to_string(::getpid());
  const QueueCleanup cleanup(name);

  bool rejected = false;
  try {
    live::ShmWriter<live::NormalizedTick> invalid(name, 3);
  } catch (const std::invalid_argument&) {
    rejected = true;
  }
  CHECK(rejected);

  live::ShmWriter<live::NormalizedTick> writer(name, 4);
  {
    live::ShmReader<live::NormalizedTick> reader(name);
    live::NormalizedTick tick;
    CHECK(!reader.try_pop(tick));
    for (std::uint64_t id = 0; id < 4; ++id) {
      const auto value = make_tick(id);
      CHECK(writer.try_push(value));
    }
    CHECK(!writer.try_push(make_tick(4)));
    check_pop(reader, 0);
    check_pop(reader, 1);
    CHECK(writer.try_push(make_tick(4)));
    CHECK(writer.try_push(make_tick(5)));
    CHECK(!writer.try_push(make_tick(6)));
  }

  {
    live::ShmReader<live::NormalizedTick> reopened_reader(name);
    for (std::uint64_t id = 2; id < 6; ++id) check_pop(reopened_reader, id);
    live::NormalizedTick tick;
    CHECK(!reopened_reader.try_pop(tick));
    std::thread poller([&]() {
      while (!reopened_reader.try_pop(tick)) reopened_reader.spin_wait();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    CHECK(writer.try_push(make_tick(6)));
    poller.join();
    CHECK(tick.tick_id == 6);
    CHECK(!reopened_reader.try_pop(tick));
  }
}

}  // namespace

int main() {
  try {
    test_public_shm_spsc();
    std::cout << "live_shm_tests: PASS" << std::endl;
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "live_shm_tests: FAIL: " << error.what() << std::endl;
    return 1;
  }
}
