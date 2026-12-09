#pragma once

#include "market/event.h"
#include "market/ingest/instrument_registry.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>

namespace md {

inline constexpr std::uint16_t kFixPossDupFlag = 1;

enum class FixErrorCode : std::uint8_t {
  Parse = 1,
  Dictionary = 2,
  Mapping = 3,
  UnknownMessage = 4,
  TruncatedFrame = 5,
};

struct FixError {
  FixErrorCode code{FixErrorCode::Parse};
  std::string detail;
  std::string msg_type;
  std::uint64_t frame_index{0};
  std::int64_t source_sequence{kUnavailableSequence};
};

struct FixStats {
  std::uint64_t bytes{0};
  std::uint64_t messages{0};
  std::uint64_t events{0};
  std::uint64_t rejected{0};
  std::uint64_t unknown{0};
  std::uint64_t parse{0};
  std::uint64_t dictionary{0};
  std::uint64_t mapping{0};
  std::uint64_t truncated{0};
  std::uint64_t trailing{0};
  std::map<std::string, std::uint64_t, std::less<>> type_counts{};

  std::uint64_t count(std::string_view type) const;
};

class FixDecoder {
 public:
  using EventCallback = std::function<void(const MarketEvent&)>;
  using ErrorCallback = std::function<void(const FixError&)>;

  FixDecoder(const InstrumentRegistry& registry, std::string dictionary_path,
             EventCallback event_callback = {}, ErrorCallback error_callback = {});
  ~FixDecoder();

  FixDecoder(const FixDecoder&) = delete;
  FixDecoder& operator=(const FixDecoder&) = delete;
  FixDecoder(FixDecoder&&) noexcept;
  FixDecoder& operator=(FixDecoder&&) noexcept;

  // All supplied bytes are consumed. Incomplete frames remain buffered.
  std::size_t feed(const void* data, std::size_t size);
  bool finish();
  void reset();

  std::size_t buffered_bytes() const;
  const FixStats& stats() const;

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md
