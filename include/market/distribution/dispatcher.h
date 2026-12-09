#pragma once

#include "market/distribution/message_store.h"
#include "market/distribution/overwrite_spsc.h"
#include "market/distribution/route_table.h"
#include "market/distribution/timestamp.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace md::distribution {

using ConsumerId = std::uint32_t;

struct DispatcherOptions {
  std::size_t message_capacity{4096};
  // Each consumer gets an independent ring of this size (a power of two).
  std::size_t consumer_capacity{1024};
};

struct DispatchResult {
  MessageDescriptor descriptor{};
  std::uint32_t matched{0};
  std::uint32_t enqueued{0};
  std::uint32_t overwritten{0};
};

enum class ConsumeStatus : std::uint8_t {
  Empty = 0,
  Ready = 1,
  Stale = 2,
};

struct ConsumeResult {
  ConsumeStatus status{ConsumeStatus::Empty};
  MessageDescriptor descriptor{};
  std::uint64_t skipped{0};

  bool gap() const noexcept { return skipped != 0; }
};

struct DispatcherStats {
  std::uint64_t published{0};
  std::uint64_t matched{0};
  std::uint64_t enqueued{0};
  std::uint64_t overwritten{0};
  std::int64_t last_dispatch_time_ns{0};
};

struct ConsumerStats {
  std::uint64_t enqueued{0};
  std::uint64_t consumed{0};
  std::uint64_t stale{0};
  std::uint64_t overruns{0};
  std::uint64_t dropped{0};
  std::uint64_t gaps{0};
  std::uint64_t gap_dropped{0};
  std::size_t pending{0};
};

// publish() is single-producer. Each consumer ID has exactly one consuming
// thread. Construction, registration and route updates are control-path only.
class LowLatencyDispatcher {
 public:
  explicit LowLatencyDispatcher(const RouteDefinition& routes,
                                const DispatcherOptions& options = {});

  LowLatencyDispatcher(const LowLatencyDispatcher&) = delete;
  LowLatencyDispatcher& operator=(const LowLatencyDispatcher&) = delete;

  DispatchResult publish(const MarketEvent& event) noexcept;
  ConsumeResult consume(ConsumerId consumer_id, MarketEvent& event) noexcept;
  bool read(const MessageDescriptor& descriptor, MarketEvent& event) const noexcept;

  void update_routes(const RouteDefinition& routes);
  DispatcherStats stats() const noexcept;
  ConsumerStats consumer_stats(ConsumerId consumer_id) const;
  std::size_t consumer_count() const noexcept { return consumers_.size(); }
  const TimestampSource& timestamps() const noexcept { return timestamps_; }

 private:
  struct Consumer {
    explicit Consumer(std::size_t capacity) : queue(capacity) {}

    OverwriteSpsc queue;
    alignas(64) std::atomic<std::uint64_t> enqueued{0};
    std::atomic<std::uint64_t> consumed{0};
    std::atomic<std::uint64_t> stale{0};
  };

  MessageStore store_;
  HotRouteTable routes_;
  HotThreadToken hot_token_;
  TimestampSource timestamps_;
  std::vector<std::unique_ptr<Consumer>> consumers_;

  std::atomic<std::uint64_t> published_{0};
  std::atomic<std::uint64_t> matched_{0};
  std::atomic<std::uint64_t> enqueued_{0};
  std::atomic<std::uint64_t> overwritten_{0};
  std::atomic<std::int64_t> last_dispatch_time_ns_{0};
};

}  // namespace md::distribution
