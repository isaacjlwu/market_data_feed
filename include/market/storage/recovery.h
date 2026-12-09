#pragma once

#include "market/storage/journal.h"
#include "market/storage/hot_cache.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace md::storage {

// Processing-stage clocks and storage locations are deliberately excluded from
// live/replay equivalence. Sequence, source timestamps and all market fields
// remain significant.
MarketEvent normalized_event(const MarketEvent& event) noexcept;
std::uint64_t normalized_hash(const MarketEvent& event) noexcept;
std::uint64_t normalized_hash(std::span<const MarketEvent> events) noexcept;

struct FieldDifference {
  std::string field{};
};

struct EventComparison {
  std::vector<FieldDifference> differences{};
  bool equivalent() const noexcept { return differences.empty(); }
};

EventComparison compare_normalized(const MarketEvent& live,
                                   const MarketEvent& replayed);

struct ReplayRequest {
  std::uint64_t from_sequence{1};  // Zero is normalized to one.
  std::uint64_t to_sequence{std::numeric_limits<std::uint64_t>::max()};
  std::int64_t from_time_ns{std::numeric_limits<std::int64_t>::min()};
  std::int64_t to_time_ns{std::numeric_limits<std::int64_t>::max()};
  std::optional<std::uint32_t> instrument_id{};
  std::size_t max_events{std::numeric_limits<std::size_t>::max()};
};

struct RecoveryPlan {
  Snapshot snapshot{};
  bool use_snapshot{false};
  // scan_sequence preserves intermediate quote state; from_sequence controls
  // which increment events are delivered to the downstream consumer.
  std::uint64_t scan_sequence{1};
  std::uint64_t from_sequence{1};
  std::uint64_t snapshot_sequence{0};
  ReplayRequest request{};
};

class RecoveryPlanner {
 public:
  explicit RecoveryPlanner(std::filesystem::path journal_path);
  RecoveryPlanner(std::filesystem::path journal_path,
                  std::filesystem::path snapshot_path);
  RecoveryPlanner(std::filesystem::path journal_path, Snapshot snapshot);

  RecoveryPlan plan(const ReplayRequest& request = {}) const;
  // Starts after the last globally acknowledged local sequence. Only an
  // initially unacknowledged recovery uses a snapshot; nonzero-ACK resends never
  // suppress journal increments that precede a newer snapshot.
  RecoveryPlan plan_after_ack(std::uint64_t acknowledged_sequence,
                              const ReplayRequest& request = {}) const;

  const std::filesystem::path& journal_path() const noexcept { return journal_path_; }

 private:
  std::filesystem::path journal_path_{};
  Snapshot snapshot_{};
  bool has_snapshot_{false};
};

struct RecoveryResult {
  std::vector<MarketEvent> events{};
  std::vector<MarketEvent> latest_quotes{};
  RecoveryReport recovery{};
  std::uint64_t snapshot_sequence{0};
  std::uint64_t scanned_through_sequence{0};
  std::uint64_t next_sequence{1};
  std::uint64_t normalized_hash{0};
  bool has_more{false};
};

class RecoveryReader {
 public:
  explicit RecoveryReader(std::filesystem::path journal_path);
  RecoveryResult read(const RecoveryPlan& plan) const;

 private:
  std::filesystem::path journal_path_{};
};

}  // namespace md::storage
