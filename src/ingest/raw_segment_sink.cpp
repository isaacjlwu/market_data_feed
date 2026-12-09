#include "market/ingest/raw_segment_sink.h"

#include <algorithm>
#include <utility>

namespace md::ingest {
namespace {

SegmentJournalOptions options_for(const std::filesystem::path& directory,
                                  std::uint64_t segment_bytes) {
  SegmentJournalOptions options;
  options.directory = directory;
  options.segment_bytes = segment_bytes;
  options.preload = true;
  return options;
}

}  // namespace

RawSegmentSink::RawSegmentSink(std::filesystem::path directory,
                               std::uint16_t source_id,
                               std::uint64_t segment_bytes,
                               const std::vector<std::uint32_t>& instrument_ids)
    : source_id_(source_id) {
  const auto options = options_for(directory, segment_bytes);
  std::uint32_t maximum_id = 0;
  for (const auto id : instrument_ids) maximum_id = std::max(maximum_id, id);
  writers_.resize(static_cast<std::size_t>(maximum_id) + 1);
  bool any = false;
  for (const auto id : instrument_ids) {
    if (writers_[id] != nullptr) continue;
    auto writer = std::make_unique<SegmentJournalWriter>(
        options, SegmentStreamKind::Raw, source_id_, id);
    if (writer->ok()) {
      writers_[id] = std::move(writer);
      any = true;
    }
  }
  fallback_ = std::make_unique<SegmentJournalWriter>(
      options, SegmentStreamKind::Raw, source_id_, 0);
  ok_ = any || fallback_->ok();
}

RawSegmentSink::~RawSegmentSink() { close(); }

bool RawSegmentSink::ok() const noexcept { return ok_ && !closed_; }

SegmentJournalWriter* RawSegmentSink::writer_for(
    std::uint32_t instrument_id) noexcept {
  if (instrument_id < writers_.size() && writers_[instrument_id] != nullptr) {
    return writers_[instrument_id].get();
  }
  return fallback_.get();
}

bool RawSegmentSink::record(const MarketEvent& event, SegmentCaptureKind kind,
                            const std::uint8_t* data, std::size_t size) noexcept {
  if (!ok() || data == nullptr || size == 0) {
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  auto* writer = writer_for(event.instrument_id);
  if (writer == nullptr) {
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  RawFrameView frame;
  frame.source_id = source_id_;
  frame.instrument_id = event.instrument_id;
  frame.protocol = event.protocol;
  frame.capture_kind = kind;
  frame.source_sequence = event.source_sequence;
  frame.exchange_time_ns = event.exchange_time_ns;
  frame.receive_time_ns = event.receive_time_ns;
  frame.local_sequence = event.local_sequence;
  frame.payload = std::span<const std::uint8_t>(data, size);
  if (!writer->append(frame)) {
    dropped_.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  return true;
}

bool RawSegmentSink::record_wire(const MarketEvent& event,
                                 const std::uint8_t* data,
                                 std::size_t size) noexcept {
  return record(event, SegmentCaptureKind::WireBytes, data, size);
}

void RawSegmentSink::flush() {
  for (auto& writer : writers_) {
    if (writer != nullptr) writer->flush();
  }
  if (fallback_ != nullptr) fallback_->flush();
}

void RawSegmentSink::close() noexcept {
  if (closed_) return;
  closed_ = true;
  for (auto& writer : writers_) {
    if (writer != nullptr) writer->close();
  }
  if (fallback_ != nullptr) fallback_->close();
}

std::uint64_t RawSegmentSink::dropped() const noexcept {
  return dropped_.load(std::memory_order_relaxed);
}

std::size_t RawSegmentSink::stream_count() const noexcept {
  std::size_t count = fallback_ != nullptr ? 1 : 0;
  for (const auto& writer : writers_) {
    if (writer != nullptr) ++count;
  }
  return count;
}

}  // namespace md::ingest
