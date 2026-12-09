#pragma once

#include "market/control/control_plane.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>

namespace md::control {

enum class ConsumerState : std::uint8_t {
  Unknown = 0,
  Starting,
  Running,
  Paused,
  Stopped,
  Error,
};

struct CounterSnapshot {
  std::uint64_t received{0};
  std::uint64_t dispatched{0};
  std::uint64_t dropped{0};
  std::uint64_t gaps{0};
  std::uint64_t overruns{0};
  std::uint64_t source_failovers{0};
  std::uint32_t queue_highwater{0};
};

struct SourceMetrics {
  std::uint64_t received{0};
  std::uint64_t gaps{0};
  std::uint64_t failovers{0};
};

struct ConsumerMetrics {
  std::uint64_t dispatched{0};
  std::uint64_t dropped{0};
  std::uint64_t overruns{0};
  std::uint32_t queue_highwater{0};
  ConsumerState state{ConsumerState::Unknown};
};

struct LatencySnapshot {
  std::uint64_t samples{0};
  std::int64_t p50_ns{0};
  std::int64_t p99_ns{0};
  std::int64_t p999_ns{0};
  std::int64_t max_ns{0};
};

// 分段延迟基于 MarketEvent 上的时间戳：
//   Ingest   = preprocess_time_ns - receive_time_ns   （收包到归一化完成）
//   Dispatch = dispatch_time_ns - preprocess_time_ns  （归一化完成到进入分发器）
//   Delivery = consume_time_ns - dispatch_time_ns     （入队到下游读出）
//   EndToEnd = consume_time_ns - receive_time_ns      （进程内端到端）
enum class LatencySegment : std::uint8_t {
  Ingest = 0,
  Dispatch = 1,
  Delivery = 2,
  EndToEnd = 3,
  Count = 4,
};

inline constexpr std::size_t kLatencySegmentCount =
    static_cast<std::size_t>(LatencySegment::Count);

struct MetricsSnapshot {
  CounterSnapshot counters{};
  // latency 保持为 Delivery 段，兼容既有调用方。
  LatencySnapshot latency{};
  std::array<LatencySnapshot, kLatencySegmentCount> latency_segments{};
  std::array<SourceMetrics, kMaxSources> sources{};
  std::array<ConsumerMetrics, kMaxStrategies> consumers{};
  std::uint64_t timestamp_ns{0};
  std::uint64_t elapsed_ns{0};
  double received_per_second{0.0};
  double dispatched_per_second{0.0};
};

class Metrics {
 public:
  // Values through 4095 ns have exact buckets; larger values use powers-of-two
  // ranges. Percentiles report a bucket upper bound and max remains exact.
  static constexpr std::size_t kExactLatencyNs = 4096;
  static constexpr std::size_t kLatencyBuckets = kExactLatencyNs + 64;

  Metrics() noexcept;
  Metrics(const Metrics&) = delete;
  Metrics& operator=(const Metrics&) = delete;

  bool record_received(SourceId source_id, std::uint64_t count = 1) noexcept;
  bool record_dispatched(ConsumerId consumer_id, std::uint64_t count = 1) noexcept;
  bool record_dropped(ConsumerId consumer_id, std::uint64_t count = 1) noexcept;
  bool record_gap(SourceId source_id, std::uint64_t count = 1) noexcept;
  bool record_overrun(ConsumerId consumer_id, std::uint64_t count = 1) noexcept;
  bool record_queue_highwater(ConsumerId consumer_id, std::uint32_t depth) noexcept;
  bool set_consumer_state(ConsumerId consumer_id, ConsumerState state) noexcept;
  bool record_source_failover(SourceId source_id, std::uint64_t count = 1) noexcept;
  // 记录 Delivery 段延迟；负值（时间戳缺失或乱序）会被忽略。
  void record_latency_ns(std::int64_t latency_ns) noexcept;
  void record_latency_segment(LatencySegment segment, std::int64_t latency_ns) noexcept;
  void record_latency_breakdown(std::int64_t ingest_ns, std::int64_t dispatch_ns,
                                std::int64_t delivery_ns,
                                std::int64_t end_to_end_ns) noexcept;

  // Snapshot and proc sampling are background/control-side operations.
  MetricsSnapshot snapshot() const;
  MetricsSnapshot snapshot_at(std::uint64_t now_ns) const;

 private:
  struct SourceCounters {
    std::atomic<std::uint64_t> received{0};
    std::atomic<std::uint64_t> gaps{0};
    std::atomic<std::uint64_t> failovers{0};
  };

  struct ConsumerCounters {
    std::atomic<std::uint64_t> dispatched{0};
    std::atomic<std::uint64_t> dropped{0};
    std::atomic<std::uint64_t> overruns{0};
    std::atomic<std::uint32_t> queue_highwater{0};
    std::atomic<std::uint8_t> state{0};
  };

  struct LatencyCounters {
    std::array<std::atomic<std::uint64_t>, kLatencyBuckets> buckets{};
    std::atomic<std::uint64_t> samples{0};
    std::atomic<std::int64_t> max{0};
  };

  static std::size_t latency_bucket(std::int64_t latency_ns) noexcept;
  static std::int64_t bucket_upper_bound(std::size_t bucket) noexcept;
  static std::int64_t percentile(const std::array<std::uint64_t, kLatencyBuckets>& buckets,
                                 std::uint64_t samples, std::uint64_t per_mille) noexcept;

  std::atomic<std::uint64_t> received_{0};
  std::atomic<std::uint64_t> dispatched_{0};
  std::atomic<std::uint64_t> dropped_{0};
  std::atomic<std::uint64_t> gaps_{0};
  std::atomic<std::uint64_t> overruns_{0};
  std::atomic<std::uint64_t> failovers_{0};
  std::atomic<std::uint32_t> queue_highwater_{0};

  std::array<SourceCounters, kMaxSources> sources_{};
  std::array<ConsumerCounters, kMaxStrategies> consumers_{};
  std::array<LatencyCounters, kLatencySegmentCount> latency_segments_{};

  mutable std::mutex snapshot_mutex_;
  mutable bool snapshot_initialized_{false};
  mutable std::uint64_t last_snapshot_ns_{0};
  mutable std::uint64_t last_received_{0};
  mutable std::uint64_t last_dispatched_{0};
};

struct ProcSample {
  std::uint64_t rss_bytes{0};
  std::uint64_t voluntary_context_switches{0};
  std::uint64_t nonvoluntary_context_switches{0};
  std::uint64_t total_context_switches() const noexcept {
    return voluntary_context_switches + nonvoluntary_context_switches;
  }
};

enum class ProcErrorCode : std::uint8_t {
  None = 0,
  PermissionDenied,
  OpenFailed,
  ReadFailed,
  ParseFailed,
  Unsupported,
};

struct ProcError {
  ProcErrorCode code{ProcErrorCode::None};
  int system_errno{0};
  std::string message{};
};

class ProcSelfSampler {
 public:
  ProcSelfSampler();
  // Explicit paths make parser and operating-system error behavior testable;
  // production uses the default /proc/self paths.
  ProcSelfSampler(std::string stat_path, std::string status_path);

  bool sample(ProcSample& sample, ProcError& error) const;

 private:
  std::string stat_path_;
  std::string status_path_;
};

}  // namespace md::control
