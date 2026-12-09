#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace md::storage {

// receive_time_ns controls retention; exchange_time_ns (with receive_time_ns as
// fallback) is used by time-range reads.
std::int64_t event_time_ns(const MarketEvent& event) noexcept;

struct HotCacheConfig {
  std::size_t event_capacity{4096};
  std::size_t instrument_capacity{1024};
  std::int64_t retention_ns{0};  // Zero disables time-based eviction.
};

struct HotCacheStats {
  std::uint64_t published{0};
  std::uint64_t rejected{0};
  std::uint64_t evicted_by_capacity{0};
  std::uint64_t evicted_by_time{0};
};

struct CatchUpResult {
  std::vector<MarketEvent> events{};
  std::uint64_t next_sequence{0};
  bool gap{false};
  bool has_more{false};
};

// Single-writer fixed-capacity storage. publish() never allocates after the
// constructor returns. Returned latest-event pointers remain valid until that
// instrument/kind is replaced or the cache is destroyed.
class HotCache {
 public:
  explicit HotCache(HotCacheConfig config = {});
  explicit HotCache(std::size_t event_capacity,
                    std::int64_t retention_ns = 0,
                    std::size_t instrument_capacity = 1024);

  HotCache(const HotCache&) = delete;
  HotCache& operator=(const HotCache&) = delete;

  // Events must have positive, strictly increasing local_sequence values.
  // False means stale/duplicate input or exhaustion of instrument slots.
  bool publish(const MarketEvent& event) noexcept;

  bool empty() const noexcept { return size_ == 0; }
  std::size_t size() const noexcept { return size_; }
  std::size_t capacity() const noexcept { return events_.size(); }
  std::size_t instrument_count() const noexcept { return instrument_count_; }
  std::uint64_t oldest_sequence() const noexcept;
  std::uint64_t newest_sequence() const noexcept;
  HotCacheStats stats() const noexcept { return stats_; }

  const MarketEvent* find_sequence(std::uint64_t sequence) const noexcept;
  const MarketEvent* latest_quote(std::uint32_t instrument_id) const noexcept;
  const MarketEvent* latest_trade(std::uint32_t instrument_id) const noexcept;
  const MarketEvent* latest_order_book(std::uint32_t instrument_id) const noexcept;

  // All range endpoints are inclusive. Reversed and out-of-cache ranges return
  // an empty vector rather than throwing.
  std::vector<MarketEvent> read_sequence_range(
      std::uint64_t first,
      std::uint64_t last = std::numeric_limits<std::uint64_t>::max()) const;
  std::vector<MarketEvent> read_time_range(
      std::int64_t first,
      std::int64_t last = std::numeric_limits<std::int64_t>::max()) const;
  std::vector<MarketEvent> read_instrument_range(
      std::uint32_t instrument_id, std::uint64_t first_sequence = 1,
      std::uint64_t last_sequence = std::numeric_limits<std::uint64_t>::max()) const;

  CatchUpResult catch_up(
      std::uint64_t acknowledged_sequence,
      std::size_t max_events = std::numeric_limits<std::size_t>::max()) const;
  CatchUpResult catch_up_instrument(
      std::uint32_t instrument_id, std::uint64_t acknowledged_sequence,
      std::size_t max_events = std::numeric_limits<std::size_t>::max()) const;

 private:
  struct InstrumentSlot {
    bool occupied{false};
    bool quote_valid{false};
    bool trade_valid{false};
    bool order_book_valid{false};
    std::uint32_t instrument_id{0};
    MarketEvent quote{};
    MarketEvent trade{};
    MarketEvent order_book{};
  };

  const MarketEvent& at(std::size_t index) const noexcept;
  const InstrumentSlot* find_instrument(std::uint32_t instrument_id) const noexcept;
  InstrumentSlot* acquire_instrument(std::uint32_t instrument_id) noexcept;
  CatchUpResult catch_up_impl(std::uint64_t acknowledged_sequence,
                              bool filter_instrument,
                              std::uint32_t instrument_id,
                              std::size_t max_events) const;

  HotCacheConfig config_{};
  std::vector<MarketEvent> events_{};
  std::vector<InstrumentSlot> instruments_{};
  std::size_t head_{0};
  std::size_t size_{0};
  std::size_t instrument_count_{0};
  HotCacheStats stats_{};
};

}  // namespace md::storage
