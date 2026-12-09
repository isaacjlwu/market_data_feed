#pragma once

#include "market/event.h"
#include "market/spsc_queue.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_set>
#include <vector>

namespace md {

using SubscriberId = std::uint64_t;

enum class OverflowPolicy : std::uint8_t {
  DISCONNECT_SLOW = 0,
  DROP_WITH_REPORT = 1,
};

enum class ControlResult : std::uint8_t {
  DISCONNECT_SLOW = 0,
  DROP_WITH_REPORT = 1,
};

struct SubscriptionOptions {
  // SpscQueue requires a non-zero power-of-two capacity.
  std::size_t queue_capacity{1024};
  OverflowPolicy overflow_policy{OverflowPolicy::DISCONNECT_SLOW};
  // An empty filter subscribes to every instrument.
  std::vector<std::uint32_t> instruments{};
};

struct DispatchReport {
  std::size_t matched{0};
  std::size_t delivered{0};
  std::size_t dropped{0};
  std::size_t disconnected{0};
};

struct ControlEvent {
  SubscriberId subscriber_id{0};
  ControlResult result{ControlResult::DISCONNECT_SLOW};
  std::uint64_t local_sequence{0};
  std::uint64_t dropped_total{0};
};

struct SubscriberStats {
  bool active{false};
  std::size_t pending{0};
  std::size_t capacity{0};
  std::uint64_t delivered{0};
  std::uint64_t drained{0};
  std::uint64_t dropped{0};
  std::uint64_t disconnected{0};
};

// publish/subscribe form a single-producer control plane. Each subscription may
// have one consumer, which must be stopped before the Dispatcher is destroyed.
class Dispatcher {
 public:
  Dispatcher() = default;
  ~Dispatcher() = default;

  Dispatcher(const Dispatcher&) = delete;
  Dispatcher& operator=(const Dispatcher&) = delete;

  SubscriberId subscribe(const SubscriptionOptions& options);

  DispatchReport publish(const MarketEvent& event);

  bool drain_one(SubscriberId subscriber_id, MarketEvent& event);
  std::size_t drain_for_consumer(SubscriberId subscriber_id,
                                 std::vector<MarketEvent>& events,
                                 std::size_t max_events);

  SubscriberStats stats(SubscriberId subscriber_id) const;
  bool is_active(SubscriberId subscriber_id) const;
  std::vector<ControlEvent> take_control_events();

 private:
  struct Subscriber {
    Subscriber(SubscriberId subscriber_id, const SubscriptionOptions& options);

    SubscriberId id;
    OverflowPolicy overflow_policy;
    std::size_t capacity;
    std::unordered_set<std::uint32_t> instruments;
    SpscQueue<MarketEvent> queue;
    std::atomic<bool> active{true};
    std::atomic<std::uint64_t> delivered{0};
    std::atomic<std::uint64_t> drained{0};
    std::atomic<std::uint64_t> dropped{0};
    std::atomic<std::uint64_t> disconnected{0};
  };

  Subscriber& subscriber(SubscriberId subscriber_id);
  const Subscriber& subscriber(SubscriberId subscriber_id) const;
  void report_control(Subscriber& subscriber, ControlResult result,
                      std::uint64_t local_sequence);

  std::vector<std::unique_ptr<Subscriber>> subscribers_;
  SubscriberId next_subscriber_id_{1};
  mutable std::mutex registry_mutex_;
  std::mutex control_mutex_;
  std::vector<ControlEvent> control_events_;
};

}  // namespace md
