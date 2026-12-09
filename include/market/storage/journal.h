#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <vector>

namespace md {

inline constexpr std::uint32_t kJournalVersion = 1;
inline constexpr std::size_t kJournalHeaderSize = 32;
inline constexpr std::size_t kJournalBatchRecords = 128;
inline constexpr std::size_t kJournalBatchBytes = 64 * 1024;

std::uint32_t crc32(std::span<const std::byte> bytes) noexcept;

enum class RecoveryStatus : std::uint8_t {
  Ok = 0,
  IncompleteTail = 1,
  CorruptRecord = 2,
  IoError = 3,
};

struct RecoveryReport {
  RecoveryStatus status{RecoveryStatus::Ok};
  bool repaired{false};
  std::uint64_t file_size{0};
  std::uint64_t valid_bytes{0};
  std::uint64_t records{0};
  std::uint64_t last_local_sequence{0};
  std::uint64_t fault_offset{0};
};

struct Snapshot {
  std::uint64_t last_local_sequence{0};
  // At most one Quote event per instrument, ordered by instrument_id.
  std::vector<MarketEvent> latest_quotes{};
};

struct ReplayResult {
  std::uint64_t from_sequence{0};
  std::vector<MarketEvent> events{};
  std::vector<MarketEvent> latest_quotes{};
  RecoveryReport recovery{};
};

struct JournalStats {
  std::uint64_t accepted{0};
  std::uint64_t dropped{0};
  std::uint64_t written{0};
  std::uint64_t batches{0};
  std::uint64_t checkpoints{0};
  std::size_t pending{0};
  std::size_t queue_capacity{0};
  bool closed{false};
  bool failed{false};
  int error_code{0};
};

// append is safe for multiple producers; accepted events are sequenced in
// mutex order. Only checkpoint fsyncs the journal. Recovery never changes
// session identity/state or fabricates missing Session events.
class AsyncJournal {
 public:
  explicit AsyncJournal(const std::filesystem::path& path,
                        std::size_t queue_capacity = 4096);
  ~AsyncJournal();

  AsyncJournal(const AsyncJournal&) = delete;
  AsyncJournal& operator=(const AsyncJournal&) = delete;

  // Returns the assigned local_sequence, or nullopt when closed/full/failed.
  std::optional<std::uint64_t> append(const MarketEvent& event);
  // Accepts a sequence assigned by the core pipeline. The input sequence must be
  // exactly the next journal sequence; record offset/index are still owned here.
  std::optional<std::uint64_t> append_sequenced(const MarketEvent& event);

  // Waits for all events accepted before this call to reach the kernel.
  bool flush();
  // Flushes and fsyncs the journal file.
  bool checkpoint();
  void close();

  JournalStats stats() const;
  std::uint64_t last_local_sequence() const;

  // Flushes accepted events and atomically replaces snapshot_path.
  Snapshot write_snapshot(const std::filesystem::path& snapshot_path);

  static RecoveryReport recover(const std::filesystem::path& journal_path);
  static Snapshot load_snapshot(const std::filesystem::path& snapshot_path);
  // from_sequence is inclusive. Zero means all events, or the event following
  // the supplied snapshot. A supplied snapshot forbids an explicit overlap.
  static ReplayResult replay(const std::filesystem::path& journal_path,
                             std::uint64_t from_sequence = 0,
                             const Snapshot* snapshot = nullptr);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md
