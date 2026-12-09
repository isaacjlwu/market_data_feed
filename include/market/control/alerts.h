#pragma once

#include "market/control/control_plane.h"

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>

namespace md::control {

enum class AlertKind : std::uint8_t {
  Disconnect = 0,
  Loss,
  Latency,
  Resource,
  Divergence,
  Overrun,
};

enum class AlertSeverity : std::uint8_t { Info = 0, Warning, Critical };
enum class AlertAction : std::uint8_t { None = 0, PauseSource, PauseConsumer };

struct AlertObservation {
  SourceId source_id{kAnySource};
  ConsumerId consumer_id{kAnyStrategy};
  bool connected{true};
  std::uint64_t disconnected_ns{0};
  std::uint64_t lost_messages{0};
  std::uint64_t latency_p99_ns{0};
  std::uint64_t latency_p999_ns{0};
  std::uint64_t rss_bytes{0};
  std::uint64_t context_switches{0};
  std::int64_t divergence_ns{0};
  std::uint64_t overruns{0};
  std::uint32_t queue_highwater{0};
  std::uint32_t queue_capacity{0};
};

struct AlertOptions {
  std::size_t queue_capacity{256};
  bool pause_source_on_disconnect{false};
  bool pause_source_on_loss{false};
  bool pause_source_on_divergence{false};
  bool pause_consumer_on_latency{false};
  bool pause_consumer_on_resource{false};
  bool pause_consumer_on_overrun{false};
};

struct AlertEvent {
  AlertKind kind{AlertKind::Disconnect};
  AlertSeverity severity{AlertSeverity::Warning};
  SourceId source_id{kAnySource};
  ConsumerId consumer_id{kAnyStrategy};
  bool active{false};
  std::uint64_t observed{0};
  std::uint64_t threshold{0};
  std::uint64_t timestamp_ns{0};
  AlertAction action{AlertAction::None};
};

class AlertManager {
 public:
  using Callback = std::function<void(const AlertEvent&)>;
  static constexpr std::size_t kMaxQueueCapacity = 1024;
  static constexpr std::size_t kMaxActiveAlerts = 256;

  explicit AlertManager(ControlPlane& control, AlertOptions options = {},
                        Callback callback = {});
  ~AlertManager();

  AlertManager(const AlertManager&) = delete;
  AlertManager& operator=(const AlertManager&) = delete;

  // A transition is emitted when a threshold is crossed and again after the
  // observation recovers. A zero threshold disables that alert dimension.
  void evaluate(const AlertObservation& observation, std::uint64_t timestamp_ns = 0);
  bool recover(AlertKind kind, SourceId source_id, ConsumerId consumer_id,
               std::uint64_t timestamp_ns = 0);

  bool pause_source(SourceId source_id, std::uint64_t timestamp_ns = 0) noexcept;
  bool resume_source(SourceId source_id, std::uint64_t timestamp_ns = 0) noexcept;
  bool pause_consumer(ConsumerId consumer_id, std::uint64_t timestamp_ns = 0) noexcept;
  bool resume_consumer(ConsumerId consumer_id, std::uint64_t timestamp_ns = 0) noexcept;

  void flush();
  std::size_t pending() const;
  std::uint64_t dropped_notifications() const noexcept;

 private:
  struct AlertState {
    bool occupied{false};
    bool active{false};
    AlertKind kind{AlertKind::Disconnect};
    SourceId source_id{kAnySource};
    ConsumerId consumer_id{kAnyStrategy};
    std::uint64_t observed{0};
    std::uint64_t threshold{0};
  };

  void update_locked(AlertKind kind, bool breached, std::uint64_t observed,
                     std::uint64_t threshold, SourceId source_id,
                     ConsumerId consumer_id, std::uint64_t timestamp_ns);
  bool enqueue_locked(const AlertEvent& event);
  AlertAction action_for(AlertKind kind) const noexcept;
  void run() noexcept;
  void apply(AlertAction action, bool active, SourceId source_id,
             ConsumerId consumer_id, std::uint64_t timestamp_ns) noexcept;

  ControlPlane& control_;
  AlertOptions options_;
  Callback callback_;
  std::size_t queue_capacity_;

  mutable std::mutex mutex_;
  std::condition_variable not_empty_;
  std::condition_variable idle_;
  std::array<AlertEvent, kMaxQueueCapacity> queue_{};
  std::size_t head_{0};
  std::size_t size_{0};
  std::uint64_t submitted_{0};
  std::uint64_t completed_{0};
  bool stopping_{false};
  std::array<AlertState, kMaxActiveAlerts> states_{};
  std::atomic<std::uint64_t> dropped_{0};
  std::thread worker_;
};

}  // namespace md::control
