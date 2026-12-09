#include "market/distribution/dispatcher.h"

#include <bit>
#include <stdexcept>

namespace md::distribution {

LowLatencyDispatcher::LowLatencyDispatcher(const RouteDefinition& routes,
                                           const DispatcherOptions& options)
    : store_(options.message_capacity),
      routes_(routes, 1),
      hot_token_(routes_.register_hot_thread()) {
  consumers_.reserve(routes.subscriptions.size());
  for (std::size_t index = 0; index < routes.subscriptions.size(); ++index) {
    consumers_.push_back(std::make_unique<Consumer>(options.consumer_capacity));
  }
}

DispatchResult LowLatencyDispatcher::publish(const MarketEvent& event) noexcept {
  MarketEvent dispatched = event;
  const std::int64_t dispatch_time_ns = timestamps_.now_ns();
  dispatched.dispatch_time_ns = dispatch_time_ns;

  DispatchResult result;
  result.descriptor = store_.publish(dispatched);
  RouteReader reader = routes_.reader(hot_token_);
  SubscriberMask mask =
      reader.matches(event.instrument_id, event.kind, event.source_id);
  result.matched = static_cast<std::uint32_t>(std::popcount(mask));
  while (mask != 0) {
    const auto consumer_id = static_cast<std::size_t>(std::countr_zero(mask));
    Consumer& consumer = *consumers_[consumer_id];
    const OverwriteResult overwritten = consumer.queue.push(result.descriptor);
    consumer.enqueued.fetch_add(1, std::memory_order_relaxed);
    ++result.enqueued;
    if (overwritten.overwritten) {
      ++result.overwritten;
    }
    mask &= mask - 1;
  }

  published_.fetch_add(1, std::memory_order_relaxed);
  matched_.fetch_add(result.matched, std::memory_order_relaxed);
  enqueued_.fetch_add(result.enqueued, std::memory_order_relaxed);
  overwritten_.fetch_add(result.overwritten, std::memory_order_relaxed);
  last_dispatch_time_ns_.store(dispatch_time_ns, std::memory_order_relaxed);
  return result;
}

ConsumeResult LowLatencyDispatcher::consume(ConsumerId consumer_id,
                                            MarketEvent& event) noexcept {
  if (consumer_id >= consumers_.size()) {
    return {};
  }
  Consumer& consumer = *consumers_[consumer_id];
  PopResult popped = consumer.queue.pop();
  ConsumeResult result;
  result.descriptor = popped.descriptor;
  result.skipped = popped.skipped;
  if (!popped.available) {
    return result;
  }
  if (!store_.read(popped.descriptor, event)) {
    consumer.stale.fetch_add(1, std::memory_order_relaxed);
    result.status = ConsumeStatus::Stale;
    return result;
  }
  event.consume_time_ns = timestamps_.now_ns();
  consumer.consumed.fetch_add(1, std::memory_order_relaxed);
  result.status = ConsumeStatus::Ready;
  return result;
}

bool LowLatencyDispatcher::read(const MessageDescriptor& descriptor,
                                MarketEvent& event) const noexcept {
  return store_.read(descriptor, event);
}

void LowLatencyDispatcher::update_routes(const RouteDefinition& routes) {
  if (routes.subscriptions.size() != consumers_.size()) {
    throw std::invalid_argument("route updates cannot change the consumer count");
  }
  routes_.update(routes);
}

DispatcherStats LowLatencyDispatcher::stats() const noexcept {
  return {published_.load(std::memory_order_relaxed),
          matched_.load(std::memory_order_relaxed),
          enqueued_.load(std::memory_order_relaxed),
          overwritten_.load(std::memory_order_relaxed),
          last_dispatch_time_ns_.load(std::memory_order_relaxed)};
}

ConsumerStats LowLatencyDispatcher::consumer_stats(ConsumerId consumer_id) const {
  if (consumer_id >= consumers_.size()) {
    throw std::out_of_range("consumer ID out of range");
  }
  const Consumer& consumer = *consumers_[consumer_id];
  const OverwriteStats queue = consumer.queue.stats();
  return {consumer.enqueued.load(std::memory_order_relaxed),
          consumer.consumed.load(std::memory_order_relaxed),
          consumer.stale.load(std::memory_order_relaxed),
          queue.overruns,
          queue.dropped,
          queue.gaps,
          queue.gap_dropped,
          consumer.queue.size()};
}

}  // namespace md::distribution
