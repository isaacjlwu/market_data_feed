#pragma once

#include "market/event.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

namespace md::distribution {

using SubscriberMask = std::uint64_t;
inline constexpr std::size_t kMaxSubscribers = 64;
inline constexpr std::size_t kEventKindCount =
    static_cast<std::size_t>(md::EventKind::Heartbeat) + 1;
inline constexpr std::uint32_t kAllEventKinds =
    (std::uint32_t{1} << kEventKindCount) - 1;

constexpr std::uint32_t event_kind_bit(md::EventKind kind) noexcept {
  const auto index = static_cast<std::uint8_t>(kind);
  return index < kEventKindCount ? (std::uint32_t{1} << index) : 0;
}

struct InstrumentSector {
  std::uint32_t instrument_id{0};
  std::uint32_t sector_id{0};
};

struct RouteSubscription {
  // If false, the union of instruments and sectors is used. An empty union
  // subscribes to nothing.
  bool all_market{true};
  std::vector<std::uint32_t> instruments;
  std::vector<std::uint32_t> sectors;
  std::uint32_t event_mask{kAllEventKinds};
  // If true, allowed_sources is ignored. false plus an empty list denies all.
  bool all_sources{true};
  std::vector<std::uint16_t> allowed_sources;
};

struct RouteLimits {
  std::uint32_t max_instrument_id{0};
  std::uint32_t max_sector_id{0};
  std::uint32_t max_source_id{65535};
};

struct RouteDefinition {
  RouteLimits limits;
  std::vector<InstrumentSector> instrument_sectors;
  std::vector<RouteSubscription> subscriptions;
};

class RouteTable {
 public:
  RouteTable() = default;
  explicit RouteTable(const RouteDefinition& definition) { configure(definition); }

  void configure(const RouteDefinition& definition);
  SubscriberMask route(std::uint32_t instrument_id, md::EventKind kind) const noexcept;
  SubscriberMask matches(std::uint32_t instrument_id, md::EventKind kind,
                         std::uint16_t source_id) const noexcept;

  std::size_t subscriber_count() const noexcept { return subscriber_count_; }
  const RouteLimits& limits() const noexcept { return limits_; }

 private:
  RouteLimits limits_{};
  std::size_t subscriber_count_{0};
  std::size_t source_words_{0};
  std::vector<SubscriberMask> routes_;
  std::vector<std::uint64_t> source_masks_;
};

struct HotThreadToken {
  std::size_t slot{static_cast<std::size_t>(-1)};
};

class HotRouteTable;

class RouteReader {
 public:
  RouteReader() noexcept = default;
  ~RouteReader();

  RouteReader(const RouteReader&) = delete;
  RouteReader& operator=(const RouteReader&) = delete;
  RouteReader(RouteReader&& other) noexcept;
  RouteReader& operator=(RouteReader&& other) noexcept;

  SubscriberMask matches(std::uint32_t instrument_id, md::EventKind kind,
                         std::uint16_t source_id) const noexcept;
  void reset() noexcept;

 private:
  friend class HotRouteTable;
  RouteReader(std::atomic<std::uint64_t>& slot_epoch,
              const RouteTable& table) noexcept;

  std::atomic<std::uint64_t>* slot_epoch_{nullptr};
  const RouteTable* table_{nullptr};
};

// Fixed double buffering with epoch announcements. A writer only reclaims the
// inactive table after readers from its previous epoch have quiesced. Register
// all hot threads before starting them; readers use no mutex, hash, or allocation.
class HotRouteTable {
 public:
  explicit HotRouteTable(const RouteDefinition& initial,
                         std::size_t max_hot_threads = 1);

  HotRouteTable(const HotRouteTable&) = delete;
  HotRouteTable& operator=(const HotRouteTable&) = delete;

  HotThreadToken register_hot_thread();
  RouteReader reader(const HotThreadToken& token) const noexcept;
  void update(const RouteDefinition& definition);

  std::uint64_t epoch() const noexcept { return epoch_.load(std::memory_order_acquire); }

 private:
  struct alignas(64) HotSlot {
    std::atomic<std::uint64_t> epoch{0};
  };

  std::array<RouteTable, 2> tables_;
  std::unique_ptr<HotSlot[]> hot_slots_;
  std::size_t max_hot_threads_;
  std::size_t registered_hot_threads_{0};
  std::atomic<std::uint64_t> epoch_{0};
  std::mutex update_mutex_;
};

}  // namespace md::distribution
