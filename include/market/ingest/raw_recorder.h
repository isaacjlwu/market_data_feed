#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace md::ingest {

enum class CaptureKind : std::uint8_t { WireBytes = 0, NativeCallback = 1 };

struct RawRecordView {
  CaptureKind capture_kind{CaptureKind::WireBytes};
  Protocol protocol{Protocol::Custom};
  std::uint16_t source_id{0};
  std::uint64_t session_id{0};
  std::int64_t source_sequence{kUnavailableSequence};
  std::int64_t exchange_time_ns{kUnavailableSequence};
  std::int64_t receive_time_ns{0};
  const std::uint8_t* data{nullptr};
  std::size_t size{0};
};

struct RawRecord {
  CaptureKind capture_kind{CaptureKind::WireBytes};
  Protocol protocol{Protocol::Custom};
  std::uint16_t source_id{0};
  std::uint64_t session_id{0};
  std::int64_t source_sequence{kUnavailableSequence};
  std::int64_t exchange_time_ns{kUnavailableSequence};
  std::int64_t receive_time_ns{0};
  std::vector<std::uint8_t> bytes;
};

class RawRecorder {
 public:
  RawRecorder(const std::string& path, std::size_t queue_capacity = 1024,
              std::size_t max_payload = 64 * 1024);
  ~RawRecorder();

  bool ok() const noexcept;
  bool try_record(const RawRecordView& record) noexcept;
  bool flush();
  void close() noexcept;
  std::uint64_t recorded() const noexcept;
  std::uint64_t dropped() const noexcept;
  const std::string& last_error() const noexcept;

  static bool read(const std::string& path, std::vector<RawRecord>& records,
                   std::string& error);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md::ingest
