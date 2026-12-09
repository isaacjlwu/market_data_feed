#include "market/distribution/legacy_dispatcher.h"

#include <stdexcept>
#include <utility>

namespace md {

Dispatcher::Subscriber::Subscriber(SubscriberId subscriber_id,
                                   const SubscriptionOptions& options)
    : id(subscriber_id),
      overflow_policy(options.overflow_policy),
      capacity(options.queue_capacity),
      instruments(options.instruments.begin(), options.instruments.end()),
      queue(options.queue_capacity) {}

SubscriberId Dispatcher::subscribe(const SubscriptionOptions& options) {
  if (options.queue_capacity == 0 ||
      (options.queue_capacity & (options.queue_capacity - 1)) != 0) {
    throw std::invalid_argument(
        "subscriber queue capacity must be a non-zero power of two");
  }
  auto item = std::make_unique<Subscriber>(next_subscriber_id_++, options);
  const auto id = item->id;
  std::lock_guard lock(registry_mutex_);
  subscribers_.push_back(std::move(item));
  return id;
}

DispatchReport Dispatcher::publish(const MarketEvent& event) {
  DispatchReport report;
  for (const auto& item : subscribers_) {
    auto& target = *item;
    if (!target.active.load(std::memory_order_relaxed) ||
        (!target.instruments.empty() &&
         !target.instruments.contains(event.instrument_id))) {
      continue;
    }
    ++report.matched;
    if (target.queue.try_push(event)) {
      target.delivered.fetch_add(1, std::memory_order_relaxed);
      ++report.delivered;
      continue;
    }

    target.dropped.fetch_add(1, std::memory_order_relaxed);
    ++report.dropped;
    if (target.overflow_policy == OverflowPolicy::DISCONNECT_SLOW) {
      target.active.store(false, std::memory_order_relaxed);
      target.disconnected.fetch_add(1, std::memory_order_relaxed);
      ++report.disconnected;
      report_control(target, ControlResult::DISCONNECT_SLOW,
                     event.local_sequence);
    } else {
      report_control(target, ControlResult::DROP_WITH_REPORT,
                     event.local_sequence);
    }
  }
  return report;
}

bool Dispatcher::drain_one(SubscriberId subscriber_id, MarketEvent& event) {
  auto& target = subscriber(subscriber_id);
  if (!target.queue.try_pop(event)) {
    return false;
  }
  target.drained.fetch_add(1, std::memory_order_relaxed);
  return true;
}

std::size_t Dispatcher::drain_for_consumer(SubscriberId subscriber_id,
                                           std::vector<MarketEvent>& events,
                                           std::size_t max_events) {
  events.clear();
  auto& target = subscriber(subscriber_id);
  MarketEvent event{};
  while (events.size() < max_events && target.queue.try_pop(event)) {
    events.push_back(event);
  }
  target.drained.fetch_add(events.size(), std::memory_order_relaxed);
  return events.size();
}

SubscriberStats Dispatcher::stats(SubscriberId subscriber_id) const {
  const auto& target = subscriber(subscriber_id);
  return SubscriberStats{
      target.active.load(std::memory_order_relaxed),
      target.queue.size(),
      target.capacity,
      target.delivered.load(std::memory_order_relaxed),
      target.drained.load(std::memory_order_relaxed),
      target.dropped.load(std::memory_order_relaxed),
      target.disconnected.load(std::memory_order_relaxed),
  };
}

bool Dispatcher::is_active(SubscriberId subscriber_id) const {
  return subscriber(subscriber_id).active.load(std::memory_order_relaxed);
}

std::vector<ControlEvent> Dispatcher::take_control_events() {
  std::lock_guard lock(control_mutex_);
  return std::exchange(control_events_, {});
}

Dispatcher::Subscriber& Dispatcher::subscriber(SubscriberId subscriber_id) {
  std::lock_guard lock(registry_mutex_);
  for (const auto& item : subscribers_) {
    if (item->id == subscriber_id) {
      return *item;
    }
  }
  throw std::out_of_range("unknown subscriber");
}

const Dispatcher::Subscriber& Dispatcher::subscriber(
    SubscriberId subscriber_id) const {
  std::lock_guard lock(registry_mutex_);
  for (const auto& item : subscribers_) {
    if (item->id == subscriber_id) {
      return *item;
    }
  }
  throw std::out_of_range("unknown subscriber");
}

void Dispatcher::report_control(Subscriber& target, ControlResult result,
                                std::uint64_t local_sequence) {
  ControlEvent control{
      target.id,
      result,
      local_sequence,
      target.dropped.load(std::memory_order_relaxed),
  };
  std::lock_guard lock(control_mutex_);
  for (auto& existing : control_events_) {
    if (existing.subscriber_id == control.subscriber_id &&
        existing.result == control.result) {
      existing.local_sequence = control.local_sequence;
      existing.dropped_total = control.dropped_total;
      return;
    }
  }
  control_events_.push_back(control);
}

}  // namespace md
