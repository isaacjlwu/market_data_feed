#include "market/control/alerts.h"

#include <algorithm>
#include <utility>

namespace md::control {
namespace {

AlertSeverity severity_for(AlertKind kind) noexcept {
  switch (kind) {
    case AlertKind::Disconnect:
    case AlertKind::Overrun:
      return AlertSeverity::Critical;
    case AlertKind::Loss:
    case AlertKind::Latency:
    case AlertKind::Resource:
    case AlertKind::Divergence:
      return AlertSeverity::Warning;
  }
  return AlertSeverity::Warning;
}

std::uint64_t magnitude(std::int64_t value) noexcept {
  if (value >= 0) {
    return static_cast<std::uint64_t>(value);
  }
  return static_cast<std::uint64_t>(-(value + 1)) + 1U;
}

}  // namespace

AlertManager::AlertManager(ControlPlane& control, AlertOptions options, Callback callback)
    : control_(control),
      options_(options),
      callback_(std::move(callback)),
      queue_capacity_(std::max<std::size_t>(
          1, std::min(options.queue_capacity, kMaxQueueCapacity))),
      worker_(&AlertManager::run, this) {}

AlertManager::~AlertManager() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stopping_ = true;
  }
  not_empty_.notify_one();
  worker_.join();
}

void AlertManager::evaluate(const AlertObservation& observation,
                            std::uint64_t timestamp_ns) {
  AlertThresholds thresholds{};
  {
    const auto config = control_.read();
    thresholds = config->alerts;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  update_locked(AlertKind::Disconnect,
                thresholds.disconnect_ns > 0 && !observation.connected &&
                    observation.disconnected_ns >= thresholds.disconnect_ns,
                observation.disconnected_ns, thresholds.disconnect_ns,
                observation.source_id, kAnyStrategy, timestamp_ns);
  update_locked(AlertKind::Loss,
                thresholds.message_loss > 0 &&
                    observation.lost_messages >= thresholds.message_loss,
                observation.lost_messages, thresholds.message_loss,
                observation.source_id, kAnyStrategy, timestamp_ns);

  const bool p99_breach = thresholds.latency_p99_ns > 0 &&
                          observation.latency_p99_ns >= thresholds.latency_p99_ns;
  const bool p999_breach = thresholds.latency_p999_ns > 0 &&
                           observation.latency_p999_ns >= thresholds.latency_p999_ns;
  update_locked(AlertKind::Latency, p99_breach || p999_breach,
                p999_breach ? observation.latency_p999_ns : observation.latency_p99_ns,
                p999_breach ? thresholds.latency_p999_ns : thresholds.latency_p99_ns,
                kAnySource, observation.consumer_id, timestamp_ns);

  const std::uint64_t queue_percent =
      observation.queue_capacity == 0
          ? 0
          : static_cast<std::uint64_t>(observation.queue_highwater) * 100U /
                observation.queue_capacity;
  const bool rss_breach =
      thresholds.rss_bytes > 0 && observation.rss_bytes >= thresholds.rss_bytes;
  const bool switch_breach = thresholds.context_switches > 0 &&
                             observation.context_switches >= thresholds.context_switches;
  const bool queue_breach = thresholds.queue_highwater_percent > 0 &&
                            queue_percent >= thresholds.queue_highwater_percent;
  const std::uint64_t resource_observed =
      rss_breach ? observation.rss_bytes
                 : (switch_breach ? observation.context_switches : queue_percent);
  const std::uint64_t resource_threshold =
      rss_breach ? thresholds.rss_bytes
                 : (switch_breach ? thresholds.context_switches
                                  : thresholds.queue_highwater_percent);
  update_locked(AlertKind::Resource, rss_breach || switch_breach || queue_breach,
                resource_observed, resource_threshold, kAnySource,
                observation.consumer_id, timestamp_ns);

  const std::uint64_t divergence = magnitude(observation.divergence_ns);
  update_locked(AlertKind::Divergence,
                thresholds.divergence_ns > 0 && divergence >= thresholds.divergence_ns,
                divergence, thresholds.divergence_ns, observation.source_id,
                kAnyStrategy, timestamp_ns);
  update_locked(AlertKind::Overrun,
                thresholds.overruns > 0 && observation.overruns >= thresholds.overruns,
                observation.overruns, thresholds.overruns, kAnySource,
                observation.consumer_id, timestamp_ns);
}

void AlertManager::update_locked(AlertKind kind, bool breached,
                                 std::uint64_t observed, std::uint64_t threshold,
                                 SourceId source_id, ConsumerId consumer_id,
                                 std::uint64_t timestamp_ns) {
  AlertState* state = nullptr;
  AlertState* free_state = nullptr;
  for (AlertState& candidate : states_) {
    if (candidate.occupied && candidate.kind == kind &&
        candidate.source_id == source_id && candidate.consumer_id == consumer_id) {
      state = &candidate;
      break;
    }
    if (!candidate.occupied && free_state == nullptr) {
      free_state = &candidate;
    }
  }

  if (state == nullptr) {
    if (!breached) {
      return;
    }
    if (free_state == nullptr) {
      dropped_.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    state = free_state;
  } else if (state->active == breached) {
    state->observed = observed;
    state->threshold = threshold;
    return;
  }

  AlertEvent event{};
  event.kind = kind;
  event.severity = severity_for(kind);
  event.source_id = source_id;
  event.consumer_id = consumer_id;
  event.active = breached;
  event.observed = observed;
  event.threshold = threshold;
  event.timestamp_ns = timestamp_ns;
  event.action = action_for(kind);
  if (!enqueue_locked(event)) {
    return;
  }

  state->occupied = true;
  state->active = breached;
  state->kind = kind;
  state->source_id = source_id;
  state->consumer_id = consumer_id;
  state->observed = observed;
  state->threshold = threshold;
}

bool AlertManager::enqueue_locked(const AlertEvent& event) {
  if (size_ == queue_capacity_) {
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  const std::size_t tail = (head_ + size_) % queue_capacity_;
  queue_[tail] = event;
  ++size_;
  ++submitted_;
  not_empty_.notify_one();
  return true;
}

bool AlertManager::recover(AlertKind kind, SourceId source_id,
                           ConsumerId consumer_id, std::uint64_t timestamp_ns) {
  if (kind == AlertKind::Disconnect || kind == AlertKind::Loss ||
      kind == AlertKind::Divergence) {
    consumer_id = kAnyStrategy;
  } else {
    source_id = kAnySource;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  for (const AlertState& state : states_) {
    if (state.occupied && state.active && state.kind == kind &&
        state.source_id == source_id && state.consumer_id == consumer_id) {
      update_locked(kind, false, 0, state.threshold, source_id, consumer_id,
                    timestamp_ns);
      return true;
    }
  }
  return false;
}

AlertAction AlertManager::action_for(AlertKind kind) const noexcept {
  switch (kind) {
    case AlertKind::Disconnect:
      return options_.pause_source_on_disconnect ? AlertAction::PauseSource
                                                 : AlertAction::None;
    case AlertKind::Loss:
      return options_.pause_source_on_loss ? AlertAction::PauseSource
                                           : AlertAction::None;
    case AlertKind::Divergence:
      return options_.pause_source_on_divergence ? AlertAction::PauseSource
                                                 : AlertAction::None;
    case AlertKind::Latency:
      return options_.pause_consumer_on_latency ? AlertAction::PauseConsumer
                                                : AlertAction::None;
    case AlertKind::Resource:
      return options_.pause_consumer_on_resource ? AlertAction::PauseConsumer
                                                 : AlertAction::None;
    case AlertKind::Overrun:
      return options_.pause_consumer_on_overrun ? AlertAction::PauseConsumer
                                                : AlertAction::None;
  }
  return AlertAction::None;
}

void AlertManager::apply(AlertAction action, bool active, SourceId source_id,
                         ConsumerId consumer_id, std::uint64_t timestamp_ns) noexcept {
  switch (action) {
    case AlertAction::None:
      break;
    case AlertAction::PauseSource:
      if (active) {
        control_.pause_source(source_id, timestamp_ns);
      } else {
        control_.resume_source(source_id, timestamp_ns);
      }
      break;
    case AlertAction::PauseConsumer:
      if (active) {
        control_.pause_consumer(consumer_id, timestamp_ns);
      } else {
        control_.resume_consumer(consumer_id, timestamp_ns);
      }
      break;
  }
}

void AlertManager::run() noexcept {
  std::unique_lock<std::mutex> lock(mutex_);
  for (;;) {
    not_empty_.wait(lock, [this] { return stopping_ || size_ != 0; });
    if (size_ == 0) {
      if (stopping_) {
        return;
      }
      continue;
    }

    const AlertEvent event = queue_[head_];
    head_ = (head_ + 1) % queue_capacity_;
    --size_;
    lock.unlock();
    apply(event.action, event.active, event.source_id, event.consumer_id,
          event.timestamp_ns);
    if (callback_) {
      try {
        callback_(event);
      } catch (...) {
        // A notification sink cannot terminate the control worker.
      }
    }
    lock.lock();
    ++completed_;
    if (completed_ == submitted_) {
      idle_.notify_all();
    }
  }
}

bool AlertManager::pause_source(SourceId source_id,
                                std::uint64_t timestamp_ns) noexcept {
  return control_.pause_source(source_id, timestamp_ns);
}

bool AlertManager::resume_source(SourceId source_id,
                                 std::uint64_t timestamp_ns) noexcept {
  return control_.resume_source(source_id, timestamp_ns);
}

bool AlertManager::pause_consumer(ConsumerId consumer_id,
                                  std::uint64_t timestamp_ns) noexcept {
  return control_.pause_consumer(consumer_id, timestamp_ns);
}

bool AlertManager::resume_consumer(ConsumerId consumer_id,
                                   std::uint64_t timestamp_ns) noexcept {
  return control_.resume_consumer(consumer_id, timestamp_ns);
}

void AlertManager::flush() {
  std::unique_lock<std::mutex> lock(mutex_);
  idle_.wait(lock, [this] { return completed_ == submitted_; });
}

std::size_t AlertManager::pending() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return size_;
}

std::uint64_t AlertManager::dropped_notifications() const noexcept {
  return dropped_.load(std::memory_order_acquire);
}

}  // namespace md::control
