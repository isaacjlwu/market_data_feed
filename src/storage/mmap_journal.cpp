#include "market/mmap_journal.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <iomanip>
#include <sstream>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace md {
namespace {

constexpr std::size_t kFrameAlignment = 8;

constexpr std::array<std::uint32_t, 256> make_crc_table() {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < table.size(); ++i) {
    std::uint32_t value = i;
    for (int bit = 0; bit < 8; ++bit) {
      value = (value & 1U) != 0U ? (value >> 1U) ^ 0xEDB88320U : value >> 1U;
    }
    table[i] = value;
  }
  return table;
}

constexpr auto kCrcTable = make_crc_table();

std::size_t align_up(std::size_t value) noexcept {
  return (value + kFrameAlignment - 1) & ~(kFrameAlignment - 1);
}

std::int64_t now_ns() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::uint64_t normalize_segment_bytes(std::uint64_t requested) noexcept {
  if (requested < kMmapSegmentMinBytes) return kMmapSegmentMinBytes;
  // Keep pages naturally aligned; do not silently round to a power of two.
  return requested;
}

std::string stream_prefix(SegmentStreamKind kind) {
  return kind == SegmentStreamKind::Raw ? "raw_" : "norm_";
}

bool valid_header(const SegmentHeader& header, std::uint64_t file_size) {
  const SegmentHeader zero{};
  const bool magic_ok =
      std::memcmp(header.magic, zero.magic, sizeof(header.magic)) == 0;
  return magic_ok && header.version == 1 &&
         header.header_size == sizeof(SegmentHeader) &&
         header.segment_bytes == file_size &&
         header.segment_bytes >= kMmapSegmentMinBytes &&
         (header.stream_kind == 0 || header.stream_kind == 1);
}

}  // namespace

std::uint32_t segment_crc32(const std::uint8_t* data, std::size_t size) noexcept {
  std::uint32_t crc = 0xFFFFFFFFU;
  for (std::size_t index = 0; index < size; ++index) {
    crc = kCrcTable[(crc ^ data[index]) & 0xFFU] ^ (crc >> 8U);
  }
  return crc ^ 0xFFFFFFFFU;
}

std::string SegmentJournalWriter::segment_file_name(SegmentStreamKind kind,
                                                    std::uint16_t source_id,
                                                    std::uint32_t instrument_id,
                                                    std::uint64_t sequence) {
  std::ostringstream out;
  out << std::hex << std::setfill('0');
  if (kind == SegmentStreamKind::Raw) {
    out << "raw_" << std::setw(4) << source_id << '_' << std::setw(8)
        << instrument_id << '_' << std::setw(8) << sequence << ".journal";
  } else {
    out << "norm_" << std::setw(8) << sequence << ".journal";
  }
  return out.str();
}

std::vector<std::filesystem::path> list_segment_files(
    const std::filesystem::path& directory, SegmentStreamKind kind) {
  std::vector<std::filesystem::path> files;
  std::error_code error;
  if (!std::filesystem::is_directory(directory, error)) return files;
  const std::string prefix = stream_prefix(kind);
  for (const auto& entry : std::filesystem::directory_iterator(directory, error)) {
    if (error) break;
    if (!entry.is_regular_file(error)) continue;
    const std::string name = entry.path().filename().string();
    if (name.size() <= prefix.size() + 8) continue;
    if (name.compare(0, prefix.size(), prefix) != 0) continue;
    if (name.compare(name.size() - 8, 8, ".journal") != 0) continue;
    files.push_back(entry.path());
  }
  std::sort(files.begin(), files.end());
  return files;
}

SegmentJournalWriter::SegmentJournalWriter(SegmentJournalOptions options,
                                           SegmentStreamKind kind,
                                           std::uint16_t source_id,
                                           std::uint32_t instrument_id)
    : options_(std::move(options)),
      kind_(kind),
      source_id_(source_id),
      instrument_id_(instrument_id) {
  options_.segment_bytes = normalize_segment_bytes(options_.segment_bytes);
  preload_enabled_ = options_.preload;
  std::error_code error;
  std::filesystem::create_directories(options_.directory, error);
  if (error) {
    error_ = "cannot create mmap journal directory: " + error.message();
    ok_ = false;
    return;
  }
  auto opened = open_segment(1, SegmentStatus::Normal);
  if (opened.segment.base == nullptr) {
    error_ = std::move(opened.error);
    ok_ = false;
    return;
  }
  current_ = opened.segment;
  ok_ = true;
}

SegmentJournalWriter::~SegmentJournalWriter() {
  close();
  if (preloaded_.valid()) {
    try {
      auto result = preloaded_.get();
      release_segment(result.segment, false);
    } catch (...) {
    }
  }
}

bool SegmentJournalWriter::ok() const noexcept {
  return ok_ && !closed_;
}

SegmentJournalWriter::OpenResult SegmentJournalWriter::open_segment(
    std::uint64_t sequence, SegmentStatus status) const {
  OpenResult result;
  const auto path = options_.directory /
                    segment_file_name(kind_, source_id_, instrument_id_, sequence);
  const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
  if (fd < 0) {
    result.error = "open segment failed: " + std::string(std::strerror(errno));
    return result;
  }
  if (::ftruncate(fd, static_cast<off_t>(options_.segment_bytes)) != 0) {
    result.error = "ftruncate segment failed: " + std::string(std::strerror(errno));
    ::close(fd);
    return result;
  }
  void* mapped = ::mmap(nullptr, static_cast<std::size_t>(options_.segment_bytes),
                        PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  const int saved_errno = errno;
  ::close(fd);
  if (mapped == MAP_FAILED) {
    result.error = "mmap segment failed: " + std::string(std::strerror(saved_errno));
    return result;
  }

  auto* header = static_cast<SegmentHeader*>(mapped);
  *header = SegmentHeader{};
  header->version = 1;
  header->header_size = sizeof(SegmentHeader);
  header->segment_bytes = options_.segment_bytes;
  header->segment_sequence = sequence;
  header->stream_kind = static_cast<std::uint32_t>(kind_);
  header->source_id = source_id_;
  header->instrument_id = instrument_id_;
  header->write_offset = sizeof(SegmentHeader);
  header->frame_count = 0;
  header->status = static_cast<std::uint32_t>(status);
  header->created_time_ns = now_ns();

  result.segment.path = path;
  result.segment.base = static_cast<std::uint8_t*>(mapped);
  result.segment.size = static_cast<std::size_t>(options_.segment_bytes);
  result.segment.sequence = sequence;
  result.segment.write_offset = sizeof(SegmentHeader);
  result.segment.frames = 0;
  return result;
}

void SegmentJournalWriter::schedule_preload() {
  if (!preload_enabled_ || preload_scheduled_ || closed_) return;
  const std::uint64_t sequence = current_.sequence + 1;
  try {
    preloaded_ = std::async(std::launch::async,
                            [this, sequence] { return open_segment(sequence, SegmentStatus::PreOpen); });
    preload_scheduled_ = true;
  } catch (...) {
    preload_scheduled_ = false;
  }
}

void SegmentJournalWriter::release_segment(Segment& segment, bool sync) noexcept {
  if (segment.base == nullptr) return;
  if (sync) {
    ::msync(segment.base, segment.size, MS_SYNC);
  }
  ::munmap(segment.base, segment.size);
  segment.base = nullptr;
  segment.size = 0;
  segment.write_offset = 0;
}

bool SegmentJournalWriter::rotate() noexcept {
  if (!ok_ || closed_) return false;
  OpenResult next;
  if (preloaded_.valid()) {
    try {
      next = preloaded_.get();
    } catch (const std::exception& error) {
      next.error = error.what();
    } catch (...) {
      next.error = "preload failed";
    }
    preload_scheduled_ = false;
  } else {
    next = open_segment(current_.sequence + 1, SegmentStatus::PreOpen);
  }
  if (next.segment.base == nullptr) {
    error_ = next.error.empty() ? "cannot open next mmap segment" : next.error;
    return false;
  }

  // Sealing is a visibility event only; msync happens on flush/close so the hot
  // rotation path stays free of durable-I/O jitter.
  auto* header = reinterpret_cast<SegmentHeader*>(current_.base);
  std::atomic_ref<std::uint32_t>(header->status)
      .store(static_cast<std::uint32_t>(SegmentStatus::Sealed),
             std::memory_order_release);

  auto* next_header = reinterpret_cast<SegmentHeader*>(next.segment.base);
  std::atomic_ref<std::uint32_t>(next_header->status)
      .store(static_cast<std::uint32_t>(SegmentStatus::Normal),
             std::memory_order_release);

  current_ = next.segment;
  ++segments_;
  schedule_preload();
  return true;
}

bool SegmentJournalWriter::append(const RawFrameView& frame) noexcept {
  if (!ok() || frame.payload.empty()) {
    ++dropped_;
    return false;
  }
  const std::size_t payload_size = frame.payload.size();
  if (payload_size > options_.segment_bytes - sizeof(SegmentHeader) -
                         sizeof(SegmentFrameHeader)) {
    error_ = "frame payload exceeds segment capacity";
    ++dropped_;
    return false;
  }
  const std::size_t frame_bytes =
      align_up(sizeof(SegmentFrameHeader) + payload_size);
  if (current_.write_offset + frame_bytes > current_.size) {
    if (!rotate()) {
      ++dropped_;
      return false;
    }
  }
  if (current_.write_offset + frame_bytes > current_.size) {
    error_ = "frame does not fit in an empty segment";
    ++dropped_;
    return false;
  }

  auto* header = reinterpret_cast<SegmentFrameHeader*>(current_.base +
                                                       current_.write_offset);
  std::atomic_ref<std::uint32_t>(header->payload_bytes)
      .store(0, std::memory_order_relaxed);
  header->magic = 0x4D444652u;
  header->header_size = sizeof(SegmentFrameHeader);
  header->flags = 0;
  header->crc32 = 0;
  header->stream_sequence = next_stream_sequence_;
  header->local_sequence = frame.local_sequence;
  header->source_sequence = frame.source_sequence;
  header->exchange_time_ns = frame.exchange_time_ns;
  header->receive_time_ns = frame.receive_time_ns;
  header->source_id = frame.source_id;
  header->instrument_id = frame.instrument_id;
  header->capture_kind = static_cast<std::uint8_t>(frame.capture_kind);
  header->protocol = static_cast<std::uint8_t>(frame.protocol);

  auto* payload = current_.base + current_.write_offset + sizeof(SegmentFrameHeader);
  std::memcpy(payload, frame.payload.data(), payload_size);
  const std::size_t padding = frame_bytes - sizeof(SegmentFrameHeader) - payload_size;
  if (padding != 0) std::memset(payload + payload_size, 0, padding);
  header->crc32 = segment_crc32(payload, payload_size);
  std::atomic_ref<std::uint32_t>(header->payload_bytes)
      .store(static_cast<std::uint32_t>(payload_size), std::memory_order_release);

  current_.write_offset += frame_bytes;
  ++current_.frames;
  ++next_stream_sequence_;
  ++frames_;

  auto* segment_header = reinterpret_cast<SegmentHeader*>(current_.base);
  std::atomic_ref<std::uint64_t>(segment_header->write_offset)
      .store(current_.write_offset, std::memory_order_release);
  std::atomic_ref<std::uint64_t>(segment_header->frame_count)
      .fetch_add(1, std::memory_order_release);
  if (frames_ == 1) schedule_preload();
  return true;
}

bool SegmentJournalWriter::append_normalized(const MarketEvent& event) noexcept {
  RawFrameView frame;
  frame.source_id = event.source_id;
  frame.instrument_id = event.instrument_id;
  frame.protocol = event.protocol;
  frame.capture_kind = SegmentCaptureKind::Normalized;
  frame.source_sequence = event.source_sequence;
  frame.exchange_time_ns = event.exchange_time_ns;
  frame.receive_time_ns = event.receive_time_ns;
  frame.local_sequence = event.local_sequence;
  frame.payload = std::span<const std::uint8_t>(
      reinterpret_cast<const std::uint8_t*>(&event), sizeof(event));
  return append(frame);
}

bool SegmentJournalWriter::flush() {
  if (current_.base == nullptr) return !ok_ || closed_;
  return ::msync(current_.base, current_.size, MS_SYNC) == 0;
}

void SegmentJournalWriter::close() noexcept {
  if (closed_) return;
  closed_ = true;
  if (current_.base != nullptr) {
    auto* header = reinterpret_cast<SegmentHeader*>(current_.base);
    std::atomic_ref<std::uint64_t>(header->write_offset)
        .store(current_.write_offset, std::memory_order_release);
    std::atomic_ref<std::uint32_t>(header->status)
        .store(static_cast<std::uint32_t>(SegmentStatus::Sealed),
               std::memory_order_release);
    release_segment(current_, true);
  }
}

std::uint64_t SegmentJournalWriter::frames() const noexcept { return frames_; }
std::uint64_t SegmentJournalWriter::segments() const noexcept { return segments_; }
std::uint64_t SegmentJournalWriter::dropped() const noexcept { return dropped_; }
std::uint64_t SegmentJournalWriter::current_sequence() const noexcept {
  return current_.sequence;
}
const std::string& SegmentJournalWriter::last_error() const noexcept { return error_; }

// ---------------------------------------------------------------------------
// Reader

struct SegmentReader::Impl {
  explicit Impl(std::filesystem::path input) : path(std::move(input)) {
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
      error = "open segment failed: " + std::string(std::strerror(errno));
      return;
    }
    struct stat status {};
    if (::fstat(fd, &status) != 0 || status.st_size < 0) {
      error = "stat segment failed";
      ::close(fd);
      return;
    }
    size = static_cast<std::size_t>(status.st_size);
    if (size < sizeof(SegmentHeader)) {
      error = "segment is smaller than its header";
      ::close(fd);
      return;
    }
    void* mapped = ::mmap(nullptr, size, PROT_READ, MAP_SHARED, fd, 0);
    const int saved_errno = errno;
    ::close(fd);
    if (mapped == MAP_FAILED) {
      error = "mmap segment failed: " + std::string(std::strerror(saved_errno));
      return;
    }
    base = static_cast<const std::uint8_t*>(mapped);
    header = reinterpret_cast<const SegmentHeader*>(base);
    if (!valid_header(*header, size)) {
      error = "invalid segment header";
      ::munmap(mapped, size);
      base = nullptr;
      header = nullptr;
      return;
    }
    offset = sizeof(SegmentHeader);
    valid = true;
  }

  ~Impl() {
    if (base != nullptr) ::munmap(const_cast<std::uint8_t*>(base), size);
  }

  std::filesystem::path path{};
  const std::uint8_t* base{nullptr};
  const SegmentHeader* header{nullptr};
  std::size_t size{0};
  std::size_t offset{0};
  bool valid{false};
  std::string error{};
};

SegmentReader::SegmentReader(std::filesystem::path path)
    : impl_(std::make_unique<Impl>(std::move(path))) {}
SegmentReader::~SegmentReader() = default;

bool SegmentReader::ok() const noexcept { return impl_->valid; }

const SegmentHeader& SegmentReader::header() const noexcept { return *impl_->header; }

std::uint64_t SegmentReader::segment_sequence() const noexcept {
  return impl_->valid ? impl_->header->segment_sequence : 0;
}

void SegmentReader::reset() { impl_->offset = sizeof(SegmentHeader); }

const std::string& SegmentReader::last_error() const noexcept { return impl_->error; }

SegmentReadResult SegmentReader::next() {
  SegmentReadResult result;
  if (!impl_->valid) {
    result.status = SegmentReadStatus::Corrupt;
    result.error = impl_->error;
    return result;
  }
  const auto write_offset = std::atomic_ref<std::uint64_t>(
                                const_cast<SegmentHeader*>(impl_->header)->write_offset)
                                .load(std::memory_order_acquire);
  if (impl_->offset >= write_offset) {
    result.status = impl_->header->frame_count == 0 ? SegmentReadStatus::Empty
                                                    : SegmentReadStatus::End;
    return result;
  }
  if (write_offset > impl_->size || impl_->offset + sizeof(SegmentFrameHeader) > write_offset) {
    result.status = SegmentReadStatus::Incomplete;
    result.error = "truncated frame header";
    return result;
  }
  const auto* header =
      reinterpret_cast<const SegmentFrameHeader*>(impl_->base + impl_->offset);
  if (header->magic != 0x4D444652u ||
      header->header_size != sizeof(SegmentFrameHeader)) {
    result.status = SegmentReadStatus::Corrupt;
    result.error = "invalid frame header";
    return result;
  }
  const auto payload_bytes = std::atomic_ref<std::uint32_t>(
                                 const_cast<SegmentFrameHeader*>(header)->payload_bytes)
                                 .load(std::memory_order_acquire);
  if (payload_bytes == 0) {
    result.status = SegmentReadStatus::Incomplete;
    result.error = "frame is still being published";
    return result;
  }
  if (payload_bytes > impl_->size - impl_->offset - sizeof(SegmentFrameHeader)) {
    result.status = SegmentReadStatus::Corrupt;
    result.error = "frame payload exceeds segment";
    return result;
  }
  if (impl_->offset + sizeof(SegmentFrameHeader) + payload_bytes > write_offset) {
    result.status = SegmentReadStatus::Incomplete;
    result.error = "frame payload is not fully published";
    return result;
  }
  const auto* payload = impl_->base + impl_->offset + sizeof(SegmentFrameHeader);
  if (segment_crc32(payload, payload_bytes) != header->crc32) {
    result.status = SegmentReadStatus::Corrupt;
    result.error = "frame CRC mismatch";
    return result;
  }
  result.frame.header = *header;
  result.frame.payload.assign(payload, payload + payload_bytes);
  impl_->offset += align_up(sizeof(SegmentFrameHeader) + payload_bytes);
  result.status = SegmentReadStatus::Ok;
  return result;
}

SegmentStreamReader::SegmentStreamReader(std::filesystem::path directory,
                                         SegmentStreamKind kind)
    : directory_(std::move(directory)), kind_(kind) {
  refresh();
  ok_ = !files_.empty() || std::filesystem::is_directory(directory_);
  if (!ok_) error_ = "segment directory not found";
}

SegmentStreamReader::~SegmentStreamReader() = default;

bool SegmentStreamReader::ok() const noexcept { return ok_; }

std::uint64_t SegmentStreamReader::frames_read() const noexcept { return frames_read_; }

const std::string& SegmentStreamReader::last_error() const noexcept { return error_; }

void SegmentStreamReader::refresh() {
  auto files = list_segment_files(directory_, kind_);
  for (auto& file : files) {
    if (std::find(files_.begin(), files_.end(), file) == files_.end()) {
      files_.push_back(std::move(file));
    }
  }
}

bool SegmentStreamReader::open_next() {
  while (next_file_ < files_.size()) {
    const auto path = files_[next_file_++];
    auto reader = std::make_unique<SegmentReader>(path);
    if (!reader->ok()) {
      error_ = path.string() + ": " + reader->last_error();
      continue;
    }
    reader_ = std::move(reader);
    return true;
  }
  return false;
}

SegmentReadResult SegmentStreamReader::next() {
  for (;;) {
    if (reader_ == nullptr) {
      if (!open_next()) {
        refresh();
        if (!open_next()) {
          SegmentReadResult end;
          end.status = SegmentReadStatus::End;
          return end;
        }
      }
    }
    auto result = reader_->next();
    if (result.status == SegmentReadStatus::Ok) {
      ++frames_read_;
      return result;
    }
    if (result.status == SegmentReadStatus::Empty) {
      if (reader_->header().status ==
          static_cast<std::uint32_t>(SegmentStatus::Sealed)) {
        reader_.reset();
        continue;
      }
      // A preallocated or freshly rotated segment has no frames yet. Keep the
      // reader attached so a later poll observes the first published frame.
      return result;
    }
    if (result.status == SegmentReadStatus::End) {
      reader_.reset();
      continue;
    }
    if (result.status == SegmentReadStatus::Incomplete) {
      return result;
    }
    error_ = result.error;
    reader_.reset();
    return result;
  }
}

}  // namespace md
