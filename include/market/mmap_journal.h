#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <future>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace md {

// File-backed shared-memory journal modelled after Kungfu's yijinjing pages:
// a fixed-size mmap segment with a page header, CRC-protected frames, a
// release-published write offset, and a background preload of the next
// segment. Segment size defaults to Kungfu's 16 MiB page and never goes below
// its 2 MiB floor.
inline constexpr std::uint64_t kMmapSegmentDefaultBytes = 16ull * 1024 * 1024;
inline constexpr std::uint64_t kMmapSegmentMinBytes = 2ull * 1024 * 1024;
inline constexpr std::uint64_t kMmapSegmentMaxFrameBytes =
    kMmapSegmentDefaultBytes - 1024;

enum class SegmentStreamKind : std::uint8_t { Raw = 0, Normalized = 1 };

enum class SegmentCaptureKind : std::uint8_t {
  WireBytes = 0,
  NativeCallback = 1,
  Normalized = 2,
};

enum class SegmentStatus : std::uint8_t { PreOpen = 0, Normal = 1, Sealed = 2 };

struct alignas(64) SegmentHeader {
  char magic[8]{'M', 'D', 'S', 'E', 'G', '0', '0', '1'};
  std::uint32_t version{1};
  std::uint32_t header_size{0};
  std::uint64_t segment_bytes{0};
  std::uint64_t segment_sequence{0};
  std::uint32_t stream_kind{0};
  std::uint16_t source_id{0};
  std::uint16_t reserved0{0};
  std::uint32_t instrument_id{0};
  std::uint32_t reserved1{0};
  // Published with release after a complete frame is visible. Readers acquire
  // this value before walking frames.
  std::uint64_t write_offset{0};
  std::uint64_t frame_count{0};
  std::uint32_t status{0};
  std::uint32_t reserved2{0};
  std::int64_t created_time_ns{0};
  std::uint8_t reserved3[64]{};
};

struct SegmentFrameHeader {
  std::uint32_t magic{0x4D444652u};  // "MDFR"
  std::uint16_t header_size{0};
  std::uint16_t flags{0};
  // Published last with a release store. Zero means the writer is still filling
  // this frame, so a reader must stop at it.
  std::uint32_t payload_bytes{0};
  std::uint32_t crc32{0};
  std::uint16_t source_id{0};
  std::uint8_t capture_kind{0};
  std::uint8_t protocol{0};
  std::uint32_t instrument_id{0};
  std::uint64_t stream_sequence{0};
  std::uint64_t local_sequence{0};
  std::int64_t source_sequence{kUnavailableSequence};
  std::int64_t exchange_time_ns{kUnavailableSequence};
  std::int64_t receive_time_ns{0};
};

static_assert(sizeof(SegmentFrameHeader) == 64, "frame header stays 64 bytes");
static_assert(alignof(SegmentHeader) == 64, "segment header is cache-line aligned");

struct RawFrameView {
  std::uint16_t source_id{0};
  std::uint32_t instrument_id{0};
  Protocol protocol{Protocol::Custom};
  SegmentCaptureKind capture_kind{SegmentCaptureKind::WireBytes};
  std::int64_t source_sequence{kUnavailableSequence};
  std::int64_t exchange_time_ns{kUnavailableSequence};
  std::int64_t receive_time_ns{0};
  std::uint64_t local_sequence{0};
  std::span<const std::uint8_t> payload{};
};

struct SegmentFrame {
  SegmentFrameHeader header{};
  std::vector<std::uint8_t> payload{};
};

enum class SegmentReadStatus : std::uint8_t {
  Ok = 0,
  Empty = 1,
  End = 2,
  Corrupt = 3,
  Incomplete = 4,
};

struct SegmentReadResult {
  SegmentReadStatus status{SegmentReadStatus::Empty};
  SegmentFrame frame{};
  std::string error{};
};

struct SegmentJournalOptions {
  std::filesystem::path directory{};
  std::uint64_t segment_bytes{kMmapSegmentDefaultBytes};
  bool preload{true};
};

// Single-writer segmented journal. append() copies into the mapped segment and
// publishes the frame with release stores; it allocates, locks, and performs no
// system calls on the hot path. The next segment is mmap'ed by a background
// task so rotation only swaps an already-prepared mapping.
class SegmentJournalWriter {
 public:
  SegmentJournalWriter(SegmentJournalOptions options, SegmentStreamKind kind,
                       std::uint16_t source_id, std::uint32_t instrument_id);
  ~SegmentJournalWriter();

  SegmentJournalWriter(const SegmentJournalWriter&) = delete;
  SegmentJournalWriter& operator=(const SegmentJournalWriter&) = delete;

  bool ok() const noexcept;
  bool append(const RawFrameView& frame) noexcept;
  bool append_normalized(const MarketEvent& event) noexcept;
  bool flush();
  void close() noexcept;

  std::uint64_t frames() const noexcept;
  std::uint64_t segments() const noexcept;
  std::uint64_t dropped() const noexcept;
  std::uint64_t current_sequence() const noexcept;
  const std::string& last_error() const noexcept;

  static std::string segment_file_name(SegmentStreamKind kind,
                                       std::uint16_t source_id,
                                       std::uint32_t instrument_id,
                                       std::uint64_t sequence);

 private:
  struct Segment {
    std::filesystem::path path{};
    std::uint8_t* base{nullptr};
    std::size_t size{0};
    std::uint64_t sequence{0};
    std::uint64_t write_offset{0};
    std::uint64_t frames{0};
  };

  struct OpenResult {
    Segment segment{};
    std::string error{};
  };

  OpenResult open_segment(std::uint64_t sequence, SegmentStatus status) const;
  bool rotate() noexcept;
  void schedule_preload();
  void release_segment(Segment& segment, bool sync) noexcept;

  SegmentJournalOptions options_{};
  SegmentStreamKind kind_{SegmentStreamKind::Raw};
  std::uint16_t source_id_{0};
  std::uint32_t instrument_id_{0};

  Segment current_{};
  std::future<OpenResult> preloaded_{};
  bool preload_scheduled_{false};
  bool ok_{false};
  bool closed_{false};
  bool preload_enabled_{true};

  std::uint64_t frames_{0};
  std::uint64_t segments_{1};
  std::uint64_t dropped_{0};
  std::uint64_t next_stream_sequence_{1};
  std::string error_{};
};

// Read a single segment file.
class SegmentReader {
 public:
  explicit SegmentReader(std::filesystem::path path);
  ~SegmentReader();

  SegmentReader(const SegmentReader&) = delete;
  SegmentReader& operator=(const SegmentReader&) = delete;

  bool ok() const noexcept;
  const SegmentHeader& header() const noexcept;
  std::uint64_t segment_sequence() const noexcept;
  SegmentReadResult next();
  void reset();
  const std::string& last_error() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

// Read a stream across segment files in a directory. Files are ordered by
// segment sequence. For Normalized streams the directory normally contains one
// global stream; raw streams should be read file by file because each
// (source, instrument) pair has its own sequence.
class SegmentStreamReader {
 public:
  SegmentStreamReader(std::filesystem::path directory, SegmentStreamKind kind);
  ~SegmentStreamReader();

  SegmentStreamReader(const SegmentStreamReader&) = delete;
  SegmentStreamReader& operator=(const SegmentStreamReader&) = delete;

  bool ok() const noexcept;
  SegmentReadResult next();
  void refresh();
  std::uint64_t frames_read() const noexcept;
  const std::string& last_error() const noexcept;

 private:
  bool open_next();

  std::filesystem::path directory_{};
  SegmentStreamKind kind_{SegmentStreamKind::Normalized};
  std::vector<std::filesystem::path> files_{};
  std::size_t next_file_{0};
  std::unique_ptr<SegmentReader> reader_{};
  std::uint64_t frames_read_{0};
  bool ok_{true};
  std::string error_{};
};

std::vector<std::filesystem::path> list_segment_files(
    const std::filesystem::path& directory, SegmentStreamKind kind);

std::uint32_t segment_crc32(const std::uint8_t* data, std::size_t size) noexcept;

}  // namespace md
