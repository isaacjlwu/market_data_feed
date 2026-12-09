#pragma once

#include "market/event.h"
#include "market/mmap_journal.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <vector>

namespace md::ingest {

// Routes raw captures to per-(source, instrument) mmap segment streams.
// Instruments are registered up front so record() only performs a vector
// lookup, a memcpy, and release stores. Unknown instrument IDs fall back to the
// instrument-0 stream so a malformed event cannot allocate on the hot path.
class RawSegmentSink {
 public:
  RawSegmentSink(std::filesystem::path directory, std::uint16_t source_id,
                 std::uint64_t segment_bytes,
                 const std::vector<std::uint32_t>& instrument_ids);
  ~RawSegmentSink();

  RawSegmentSink(const RawSegmentSink&) = delete;
  RawSegmentSink& operator=(const RawSegmentSink&) = delete;

  bool ok() const noexcept;
  bool record(const MarketEvent& event, SegmentCaptureKind kind,
              const std::uint8_t* data, std::size_t size) noexcept;
  bool record_wire(const MarketEvent& event, const std::uint8_t* data,
                   std::size_t size) noexcept;
  void flush();
  void close() noexcept;
  std::uint64_t dropped() const noexcept;
  std::size_t stream_count() const noexcept;

 private:
  SegmentJournalWriter* writer_for(std::uint32_t instrument_id) noexcept;

  std::uint16_t source_id_{0};
  std::vector<std::unique_ptr<SegmentJournalWriter>> writers_{};
  std::unique_ptr<SegmentJournalWriter> fallback_{};
  std::atomic<std::uint64_t> dropped_{0};
  bool ok_{false};
  bool closed_{false};
};

}  // namespace md::ingest
