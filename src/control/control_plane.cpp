#include "market/control/control_plane.h"

#include <thread>
#include <utility>

namespace md::control {
namespace {

bool valid_strategy(StrategyId id, bool allow_wildcard) noexcept {
  return (allow_wildcard && id == kAnyStrategy) || id < kMaxStrategies;
}

bool valid_source(SourceId id, bool allow_wildcard) noexcept {
  return (allow_wildcard && id == kAnySource) || id < kMaxSources;
}

bool valid_event_mask(std::uint16_t mask) noexcept {
  return mask != 0 && (mask & static_cast<std::uint16_t>(~kAllEventKinds)) == 0;
}

bool matches(std::uint32_t configured, std::uint32_t actual,
             std::uint32_t wildcard) noexcept {
  return configured == wildcard || configured == actual;
}

bool kind_matches(std::uint16_t configured, EventKind kind) noexcept {
  const auto mask = event_kind_mask(kind);
  return mask != 0 && (configured & mask) != 0;
}

int specificity(StrategyId strategy_id, SourceId source_id,
                std::uint32_t instrument_id, std::uint16_t event_mask,
                EventKind kind) noexcept {
  int score = 0;
  if (strategy_id != kAnyStrategy) {
    ++score;
  }
  if (source_id != kAnySource) {
    ++score;
  }
  if (instrument_id != kAnyInstrument) {
    ++score;
  }
  if (event_mask == event_kind_mask(kind)) {
    ++score;
  }
  return score;
}

bool power_of_two(std::uint32_t value) noexcept {
  return value != 0 && (value & (value - 1U)) == 0;
}

}  // namespace

ConfigView::ConfigView(const ControlPlane* owner, std::size_t slot,
                       const ControlConfig* config) noexcept
    : owner_(owner), slot_(slot), config_(config) {}

ConfigView::~ConfigView() { reset(); }

ConfigView::ConfigView(ConfigView&& other) noexcept
    : owner_(std::exchange(other.owner_, nullptr)),
      slot_(other.slot_),
      config_(std::exchange(other.config_, nullptr)) {}

ConfigView& ConfigView::operator=(ConfigView&& other) noexcept {
  if (this != &other) {
    reset();
    owner_ = std::exchange(other.owner_, nullptr);
    slot_ = other.slot_;
    config_ = std::exchange(other.config_, nullptr);
  }
  return *this;
}

void ConfigView::reset() {
  if (owner_ != nullptr) {
    owner_->release_reader(slot_);
  }
  owner_ = nullptr;
  config_ = nullptr;
}

ControlPlane::ControlPlane() {
  for (std::size_t index = 0; index < audit_slots_.size(); ++index) {
    audit_slots_[index].sequence.store(index, std::memory_order_relaxed);
  }
}

ConfigView ControlPlane::read() const noexcept {
  for (;;) {
    const std::size_t slot = current_.load(std::memory_order_acquire);
    config_readers_[slot].fetch_add(1, std::memory_order_acquire);
    if (current_.load(std::memory_order_acquire) == slot) {
      return ConfigView(this, slot, &configs_[slot]);
    }
    config_readers_[slot].fetch_sub(1, std::memory_order_release);
  }
}

void ControlPlane::release_reader(std::size_t slot) const noexcept {
  config_readers_[slot].fetch_sub(1, std::memory_order_release);
}

PublishResult ControlPlane::publish(const ControlConfig& next) {
  const PublishStatus validation = validate(next);
  if (validation != PublishStatus::Ok) {
    return {validation, 0};
  }

  std::lock_guard<std::mutex> lock(publish_mutex_);
  ControlConfig staged = next;
  const std::size_t current = current_.load(std::memory_order_relaxed);
  const std::size_t target = current ^ 1U;
  while (config_readers_[target].load(std::memory_order_acquire) != 0) {
    std::this_thread::yield();
  }

  staged.generation = configs_[current].generation + 1;
  configs_[target] = staged;
  current_.store(static_cast<std::uint32_t>(target), std::memory_order_release);

  AuditRecord record{};
  record.generation = staged.generation;
  record.operation = AuditOperation::ConfigPublished;
  record.reason = AuditReason::Allowed;
  record.allowed = true;
  audit(record);
  return {PublishStatus::Ok, staged.generation};
}

AclDecision ControlPlane::check_acl(StrategyId strategy_id, SourceId source_id,
                                    std::uint32_t instrument_id,
                                    EventKind kind) const noexcept {
  const auto view = read();
  return check_acl(*view, strategy_id, source_id, instrument_id, kind);
}

AclDecision ControlPlane::check_acl(const ControlConfig& config,
                                    StrategyId strategy_id, SourceId source_id,
                                    std::uint32_t instrument_id,
                                    EventKind kind) noexcept {
  const auto event_mask = event_kind_mask(kind);
  if (event_mask == 0) {
    return {false, -1, AuditReason::InvalidEventKind};
  }

  int best_score = -1;
  int best_rule = -1;
  bool allowed = config.default_acl_allow;
  for (std::size_t index = 0; index < config.acl_count; ++index) {
    const AclRule& rule = config.acl[index];
    if (!rule.enabled || !matches(rule.strategy_id, strategy_id, kAnyStrategy) ||
        !matches(rule.source_id, source_id, kAnySource) ||
        !matches(rule.instrument_id, instrument_id, kAnyInstrument) ||
        (rule.event_mask & event_mask) == 0) {
      continue;
    }
    const int score = specificity(rule.strategy_id, rule.source_id,
                                  rule.instrument_id, rule.event_mask, kind);
    if (score >= best_score) {
      best_score = score;
      best_rule = static_cast<std::int32_t>(index);
      allowed = rule.effect == AclEffect::Allow;
    }
  }

  if (best_rule < 0) {
    return {allowed, -1, allowed ? AuditReason::Allowed : AuditReason::DefaultDeny};
  }
  return {allowed, best_rule, allowed ? AuditReason::Allowed : AuditReason::DeniedByRule};
}

AclDecision ControlPlane::authorize(StrategyId strategy_id, SourceId source_id,
                                    std::uint32_t instrument_id, EventKind kind,
                                    std::uint64_t timestamp_ns) noexcept {
  const auto view = read();
  const AclDecision decision =
      check_acl(*view, strategy_id, source_id, instrument_id, kind);
  AuditRecord record{};
  record.generation = view->generation;
  record.timestamp_ns = timestamp_ns;
  record.operation = AuditOperation::AclCheck;
  record.reason = decision.reason;
  record.strategy_id = strategy_id;
  record.source_id = source_id;
  record.instrument_id = instrument_id;
  record.event_kind = kind;
  record.allowed = decision.allowed;
  audit(record);
  return decision;
}

bool ControlPlane::subscription_allows(const ControlConfig& config,
                                       StrategyId strategy_id,
                                       std::uint32_t instrument_id,
                                       EventKind kind) noexcept {
  for (std::size_t index = 0; index < config.subscription_count; ++index) {
    const Subscription& subscription = config.subscriptions[index];
    if (subscription.enabled &&
        matches(subscription.strategy_id, strategy_id, kAnyStrategy) &&
        matches(subscription.instrument_id, instrument_id, kAnyInstrument) &&
        kind_matches(subscription.event_mask, kind)) {
      return true;
    }
  }
  return false;
}

bool ControlPlane::route_allows(const ControlConfig& config, StrategyId strategy_id,
                                SourceId source_id, std::uint32_t instrument_id,
                                EventKind kind) noexcept {
  for (std::size_t index = 0; index < config.route_count; ++index) {
    const Route& route = config.routes[index];
    if (route.enabled && matches(route.strategy_id, strategy_id, kAnyStrategy) &&
        matches(route.source_id, source_id, kAnySource) &&
        matches(route.instrument_id, instrument_id, kAnyInstrument) &&
        kind_matches(route.event_mask, kind)) {
      return true;
    }
  }
  return false;
}

bool ControlPlane::should_dispatch(StrategyId strategy_id, const MarketEvent& event,
                                   std::uint64_t timestamp_ns) noexcept {
  const auto view = read();
  AclDecision decision{};
  AuditReason reason = AuditReason::Allowed;
  bool allowed = true;
  if (strategy_id >= kMaxStrategies || event.source_id >= kMaxSources) {
    allowed = false;
    reason = AuditReason::DefaultDeny;
  } else if (event_kind_mask(event.kind) == 0) {
    allowed = false;
    reason = AuditReason::InvalidEventKind;
  } else if (source_paused(event.source_id)) {
    allowed = false;
    reason = AuditReason::SourcePaused;
  } else if (consumer_paused(strategy_id)) {
    allowed = false;
    reason = AuditReason::ConsumerPaused;
  } else if (!subscription_allows(*view, strategy_id, event.instrument_id, event.kind)) {
    allowed = false;
    reason = AuditReason::NoSubscription;
  } else if (!route_allows(*view, strategy_id, event.source_id, event.instrument_id,
                           event.kind)) {
    allowed = false;
    reason = AuditReason::NoRoute;
  } else {
    decision = check_acl(*view, strategy_id, event.source_id, event.instrument_id,
                         event.kind);
    allowed = decision.allowed;
    reason = decision.reason;
  }

  AuditRecord record{};
  record.generation = view->generation;
  record.timestamp_ns = timestamp_ns;
  record.operation = AuditOperation::Dispatch;
  record.reason = reason;
  record.strategy_id = strategy_id;
  record.source_id = event.source_id;
  record.instrument_id = event.instrument_id;
  record.event_kind = event.kind;
  record.allowed = allowed;
  audit(record);
  return allowed;
}

PublishStatus ControlPlane::validate(const ControlConfig& config) noexcept {
  if (config.subscription_count > config.subscriptions.size()) {
    return PublishStatus::TooManySubscriptions;
  }
  if (config.route_count > config.routes.size()) {
    return PublishStatus::TooManyRoutes;
  }
  if (config.acl_count > config.acl.size()) {
    return PublishStatus::TooManyAclRules;
  }
  if (config.queue_count > config.queues.size()) {
    return PublishStatus::TooManyQueueParameters;
  }

  for (std::size_t index = 0; index < config.subscription_count; ++index) {
    const Subscription& subscription = config.subscriptions[index];
    if (!valid_strategy(subscription.strategy_id, true)) {
      return PublishStatus::InvalidStrategy;
    }
    if (!valid_event_mask(subscription.event_mask)) {
      return PublishStatus::InvalidEventMask;
    }
  }
  for (std::size_t index = 0; index < config.route_count; ++index) {
    const Route& route = config.routes[index];
    if (!valid_strategy(route.strategy_id, true)) {
      return PublishStatus::InvalidStrategy;
    }
    if (!valid_source(route.source_id, true)) {
      return PublishStatus::InvalidSource;
    }
    if (!valid_event_mask(route.event_mask)) {
      return PublishStatus::InvalidEventMask;
    }
  }
  for (std::size_t index = 0; index < config.acl_count; ++index) {
    const AclRule& rule = config.acl[index];
    if (!valid_strategy(rule.strategy_id, true)) {
      return PublishStatus::InvalidStrategy;
    }
    if (!valid_source(rule.source_id, true)) {
      return PublishStatus::InvalidSource;
    }
    if (!valid_event_mask(rule.event_mask)) {
      return PublishStatus::InvalidEventMask;
    }
  }
  for (std::size_t index = 0; index < config.queue_count; ++index) {
    const QueueParameters& queue = config.queues[index];
    if (!valid_strategy(queue.consumer_id, false)) {
      return PublishStatus::InvalidStrategy;
    }
    if (!power_of_two(queue.capacity)) {
      return PublishStatus::InvalidQueueCapacity;
    }
    if (queue.max_batch_size == 0) {
      return PublishStatus::InvalidQueueBatch;
    }
  }
  return PublishStatus::Ok;
}

bool ControlPlane::pause_source(SourceId source_id,
                                std::uint64_t timestamp_ns) noexcept {
  if (source_id >= paused_sources_.size()) {
    return false;
  }
  paused_sources_[source_id].store(true, std::memory_order_release);
  AuditRecord record{};
  record.generation = read()->generation;
  record.timestamp_ns = timestamp_ns;
  record.operation = AuditOperation::PauseSource;
  record.reason = AuditReason::Allowed;
  record.source_id = source_id;
  record.allowed = true;
  audit(record);
  return true;
}

bool ControlPlane::resume_source(SourceId source_id,
                                 std::uint64_t timestamp_ns) noexcept {
  if (source_id >= paused_sources_.size()) {
    return false;
  }
  paused_sources_[source_id].store(false, std::memory_order_release);
  AuditRecord record{};
  record.generation = read()->generation;
  record.timestamp_ns = timestamp_ns;
  record.operation = AuditOperation::ResumeSource;
  record.reason = AuditReason::Allowed;
  record.source_id = source_id;
  record.allowed = true;
  audit(record);
  return true;
}

bool ControlPlane::pause_consumer(ConsumerId consumer_id,
                                  std::uint64_t timestamp_ns) noexcept {
  if (consumer_id >= paused_consumers_.size()) {
    return false;
  }
  paused_consumers_[consumer_id].store(true, std::memory_order_release);
  AuditRecord record{};
  record.generation = read()->generation;
  record.timestamp_ns = timestamp_ns;
  record.operation = AuditOperation::PauseConsumer;
  record.reason = AuditReason::Allowed;
  record.strategy_id = consumer_id;
  record.allowed = true;
  audit(record);
  return true;
}

bool ControlPlane::resume_consumer(ConsumerId consumer_id,
                                   std::uint64_t timestamp_ns) noexcept {
  if (consumer_id >= paused_consumers_.size()) {
    return false;
  }
  paused_consumers_[consumer_id].store(false, std::memory_order_release);
  AuditRecord record{};
  record.generation = read()->generation;
  record.timestamp_ns = timestamp_ns;
  record.operation = AuditOperation::ResumeConsumer;
  record.reason = AuditReason::Allowed;
  record.strategy_id = consumer_id;
  record.allowed = true;
  audit(record);
  return true;
}

bool ControlPlane::source_paused(SourceId source_id) const noexcept {
  return source_id < paused_sources_.size() &&
         paused_sources_[source_id].load(std::memory_order_acquire);
}

bool ControlPlane::consumer_paused(ConsumerId consumer_id) const noexcept {
  return consumer_id < paused_consumers_.size() &&
         paused_consumers_[consumer_id].load(std::memory_order_acquire);
}

void ControlPlane::audit(const AuditRecord& record) noexcept {
  std::uint64_t position = audit_write_.load(std::memory_order_relaxed);
  for (;;) {
    AuditSlot& slot = audit_slots_[position % audit_slots_.size()];
    const std::uint64_t sequence = slot.sequence.load(std::memory_order_acquire);
    if (sequence == position) {
      if (audit_write_.compare_exchange_weak(position, position + 1,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
        slot.record = record;
        slot.record.sequence = position + 1;
        slot.sequence.store(position + 1, std::memory_order_release);
        return;
      }
      continue;
    }
    if (sequence < position) {
      audit_dropped_.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    position = audit_write_.load(std::memory_order_relaxed);
  }
}

bool ControlPlane::try_take_audit(AuditRecord& record) noexcept {
  const std::uint64_t position = audit_read_;
  AuditSlot& slot = audit_slots_[position % audit_slots_.size()];
  if (slot.sequence.load(std::memory_order_acquire) != position + 1) {
    return false;
  }
  record = slot.record;
  audit_read_ = position + 1;
  slot.sequence.store(position + audit_slots_.size(), std::memory_order_release);
  return true;
}

std::uint64_t ControlPlane::audit_dropped() const noexcept {
  return audit_dropped_.load(std::memory_order_acquire);
}

}  // namespace md::control
