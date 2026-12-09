#pragma once

#include "market/event.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>

namespace md::control {

using StrategyId = std::uint16_t;
using ConsumerId = StrategyId;
using SourceId = std::uint16_t;

inline constexpr std::size_t kMaxStrategies = 256;
inline constexpr std::size_t kMaxSources = 256;
inline constexpr std::size_t kMaxSubscriptions = 256;
inline constexpr std::size_t kMaxRoutes = 1024;
inline constexpr std::size_t kMaxAclRules = 1024;
inline constexpr std::size_t kMaxQueueParameters = 256;
inline constexpr std::size_t kAuditCapacity = 2048;
inline constexpr StrategyId kAnyStrategy = std::numeric_limits<StrategyId>::max();
inline constexpr SourceId kAnySource = std::numeric_limits<SourceId>::max();
inline constexpr std::uint32_t kAnyInstrument = std::numeric_limits<std::uint32_t>::max();
inline constexpr std::uint16_t kAllEventKinds = 0x7fU;

constexpr std::uint16_t event_kind_mask(EventKind kind) noexcept {
  const auto value = static_cast<std::uint8_t>(kind);
  return value <= static_cast<std::uint8_t>(EventKind::Heartbeat)
             ? static_cast<std::uint16_t>(1U << value)
             : std::uint16_t{0};
}

enum class AclEffect : std::uint8_t { Deny = 0, Allow = 1 };

struct Subscription {
  StrategyId strategy_id{kAnyStrategy};
  std::uint32_t instrument_id{kAnyInstrument};
  std::uint16_t event_mask{kAllEventKinds};
  bool enabled{true};
};

struct Route {
  StrategyId strategy_id{kAnyStrategy};
  SourceId source_id{kAnySource};
  std::uint32_t instrument_id{kAnyInstrument};
  std::uint16_t event_mask{kAllEventKinds};
  bool enabled{true};
};

struct AclRule {
  StrategyId strategy_id{kAnyStrategy};
  SourceId source_id{kAnySource};
  std::uint32_t instrument_id{kAnyInstrument};
  std::uint16_t event_mask{kAllEventKinds};
  AclEffect effect{AclEffect::Deny};
  bool enabled{true};
};

struct QueueParameters {
  ConsumerId consumer_id{0};
  std::uint32_t capacity{1024};
  std::uint32_t max_batch_size{64};
  bool overwrite_oldest{true};
};

struct AlertThresholds {
  std::uint64_t disconnect_ns{0};
  std::uint64_t message_loss{0};
  std::uint64_t latency_p99_ns{0};
  std::uint64_t latency_p999_ns{0};
  std::uint64_t rss_bytes{0};
  std::uint64_t context_switches{0};
  std::uint64_t divergence_ns{0};
  std::uint64_t overruns{0};
  std::uint32_t queue_highwater_percent{0};
};

struct ControlConfig {
  std::uint64_t generation{0};
  bool default_acl_allow{false};
  AlertThresholds alerts{};

  std::size_t subscription_count{0};
  std::array<Subscription, kMaxSubscriptions> subscriptions{};
  std::size_t route_count{0};
  std::array<Route, kMaxRoutes> routes{};
  std::size_t acl_count{0};
  std::array<AclRule, kMaxAclRules> acl{};
  std::size_t queue_count{0};
  std::array<QueueParameters, kMaxQueueParameters> queues{};
};

enum class PublishStatus : std::uint8_t {
  Ok = 0,
  TooManySubscriptions,
  TooManyRoutes,
  TooManyAclRules,
  TooManyQueueParameters,
  InvalidStrategy,
  InvalidSource,
  InvalidEventMask,
  InvalidQueueCapacity,
  InvalidQueueBatch,
};

struct PublishResult {
  PublishStatus status{PublishStatus::Ok};
  std::uint64_t generation{0};
  explicit operator bool() const noexcept { return status == PublishStatus::Ok; }
};

enum class AuditOperation : std::uint8_t {
  AclCheck = 0,
  Dispatch,
  ConfigPublished,
  PauseSource,
  ResumeSource,
  PauseConsumer,
  ResumeConsumer,
};

enum class AuditReason : std::uint8_t {
  None = 0,
  Allowed,
  DefaultDeny,
  DeniedByRule,
  NoSubscription,
  NoRoute,
  SourcePaused,
  ConsumerPaused,
  InvalidEventKind,
};

struct AuditRecord {
  std::uint64_t sequence{0};
  std::uint64_t generation{0};
  std::uint64_t timestamp_ns{0};
  AuditOperation operation{AuditOperation::AclCheck};
  AuditReason reason{AuditReason::None};
  StrategyId strategy_id{kAnyStrategy};
  SourceId source_id{kAnySource};
  std::uint32_t instrument_id{kAnyInstrument};
  EventKind event_kind{EventKind::Quote};
  bool allowed{false};
};

struct AclDecision {
  bool allowed{false};
  std::int32_t rule_index{-1};
  AuditReason reason{AuditReason::DefaultDeny};
};

class ControlPlane;

class ConfigView {
 public:
  ConfigView() noexcept = default;
  ~ConfigView();

  ConfigView(const ConfigView&) = delete;
  ConfigView& operator=(const ConfigView&) = delete;
  ConfigView(ConfigView&& other) noexcept;
  ConfigView& operator=(ConfigView&& other) noexcept;

  const ControlConfig& get() const noexcept { return *config_; }
  const ControlConfig& operator*() const noexcept { return *config_; }
  const ControlConfig* operator->() const noexcept { return config_; }
  bool valid() const noexcept { return config_ != nullptr; }

 private:
  friend class ControlPlane;
  ConfigView(const ControlPlane* owner, std::size_t slot,
             const ControlConfig* config) noexcept;

  void reset();

  const ControlPlane* owner_{nullptr};
  std::size_t slot_{0};
  const ControlConfig* config_{nullptr};
};

class ControlPlane {
 public:
  ControlPlane();
  ~ControlPlane() = default;

  ControlPlane(const ControlPlane&) = delete;
  ControlPlane& operator=(const ControlPlane&) = delete;

  // Readers hold a hazard reference, so a writer cannot reuse their buffer.
  // read/check/authorize/should_dispatch perform no locking or allocation.
  ConfigView read() const noexcept;
  PublishResult publish(const ControlConfig& next);

  AclDecision check_acl(StrategyId strategy_id, SourceId source_id,
                        std::uint32_t instrument_id, EventKind kind) const noexcept;
  AclDecision authorize(StrategyId strategy_id, SourceId source_id,
                        std::uint32_t instrument_id, EventKind kind,
                        std::uint64_t timestamp_ns = 0) noexcept;
  bool should_dispatch(StrategyId strategy_id, const MarketEvent& event,
                       std::uint64_t timestamp_ns = 0) noexcept;

  bool pause_source(SourceId source_id, std::uint64_t timestamp_ns = 0) noexcept;
  bool resume_source(SourceId source_id, std::uint64_t timestamp_ns = 0) noexcept;
  bool pause_consumer(ConsumerId consumer_id, std::uint64_t timestamp_ns = 0) noexcept;
  bool resume_consumer(ConsumerId consumer_id, std::uint64_t timestamp_ns = 0) noexcept;
  bool source_paused(SourceId source_id) const noexcept;
  bool consumer_paused(ConsumerId consumer_id) const noexcept;

  // The audit stream is a bounded multi-producer/single-consumer ring. Full
  // rings drop new records rather than blocking or allocating in the hot path.
  bool try_take_audit(AuditRecord& record) noexcept;
  std::uint64_t audit_dropped() const noexcept;

 private:
  friend class ConfigView;

  struct AuditSlot {
    std::atomic<std::uint64_t> sequence{0};
    AuditRecord record{};
  };

  void release_reader(std::size_t slot) const noexcept;
  static AclDecision check_acl(const ControlConfig& config, StrategyId strategy_id,
                               SourceId source_id, std::uint32_t instrument_id,
                               EventKind kind) noexcept;
  static bool subscription_allows(const ControlConfig& config, StrategyId strategy_id,
                                  std::uint32_t instrument_id, EventKind kind) noexcept;
  static bool route_allows(const ControlConfig& config, StrategyId strategy_id,
                           SourceId source_id, std::uint32_t instrument_id,
                           EventKind kind) noexcept;
  static PublishStatus validate(const ControlConfig& config) noexcept;
  void audit(const AuditRecord& record) noexcept;

  std::array<ControlConfig, 2> configs_{};
  std::atomic<std::uint32_t> current_{0};
  mutable std::array<std::atomic<std::size_t>, 2> config_readers_{};
  std::mutex publish_mutex_;

  std::array<std::atomic<bool>, kMaxSources> paused_sources_{};
  std::array<std::atomic<bool>, kMaxStrategies> paused_consumers_{};

  std::array<AuditSlot, kAuditCapacity> audit_slots_{};
  std::atomic<std::uint64_t> audit_write_{0};
  std::uint64_t audit_read_{0};
  std::atomic<std::uint64_t> audit_dropped_{0};
};

}  // namespace md::control
