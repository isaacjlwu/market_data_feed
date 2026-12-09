#pragma once

#include "market/event.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace md::preprocess {

enum class ValidationError : std::uint32_t {
  None = 0,
  InvalidScale = 1U << 0,
  InvalidTime = 1U << 1,
  InvalidPrice = 1U << 2,
  InvalidQuantity = 1U << 3,
  InvalidDepth = 1U << 4,
  InvalidSide = 1U << 5,
  InvalidOrder = 1U << 6,
  InvalidSequence = 1U << 7,
  InvalidInstrument = 1U << 8,
  CrossedBook = 1U << 9,
};

constexpr ValidationError operator|(ValidationError lhs, ValidationError rhs) {
  return static_cast<ValidationError>(static_cast<std::uint32_t>(lhs) |
                                      static_cast<std::uint32_t>(rhs));
}
constexpr ValidationError operator&(ValidationError lhs, ValidationError rhs) {
  return static_cast<ValidationError>(static_cast<std::uint32_t>(lhs) &
                                      static_cast<std::uint32_t>(rhs));
}
constexpr ValidationError& operator|=(ValidationError& lhs, ValidationError rhs) {
  lhs = lhs | rhs;
  return lhs;
}
constexpr bool has_error(ValidationError value, ValidationError bit) {
  return (static_cast<std::uint32_t>(value) & static_cast<std::uint32_t>(bit)) != 0;
}

struct ValidationResult {
  ValidationError errors{ValidationError::None};
  bool accepted() const noexcept { return errors == ValidationError::None; }
  bool has(ValidationError error) const noexcept { return has_error(errors, error); }
};

struct ValidationConfig {
  bool enforce_exchange_receive_order{true};
  bool reject_crossed_book{true};
};

class Validator {
 public:
  explicit Validator(ValidationConfig config = {}) : config_(config) {}
  ValidationResult validate(const MarketEvent& event) const noexcept;

 private:
  ValidationConfig config_;
};

// Copies every MarketEvent field and changes only preprocess_time_ns. The output
// is left untouched when validation fails or the caller supplies a negative time.
class EventNormalizer {
 public:
  explicit EventNormalizer(ValidationConfig config = {}) : validator_(config) {}
  NormalizationResult normalize(const MarketEvent& input, std::int64_t preprocess_time_ns,
                                MarketEvent& output) const noexcept;
  ValidationResult validate(const MarketEvent& input) const noexcept {
    return validator_.validate(input);
  }

 private:
  Validator validator_;
};

enum class SequenceStatus : std::uint8_t {
  Emitted = 0,
  SessionReset = 1,
  Buffered = 2,
  Duplicate = 3,
  WindowOverflow = 4,
  MissingSequence = 5,
  SourceCapacity = 6,
  OutputFull = 7,
  NotSequenced = 8,
};

struct Gap {
  bool present{false};
  std::uint16_t source_id{0};
  std::uint64_t session_id{0};
  std::int64_t first_sequence{0};
  std::int64_t last_sequence{0};
};

enum class ArqReason : std::uint8_t { GapDetected = 0, WindowOverflow = 1 };

// A descriptor only: transport, retry pacing and response handling belong to the
// feed owner. Both sequence endpoints are inclusive.
struct ArqRequest {
  bool present{false};
  ArqReason reason{ArqReason::GapDetected};
  std::uint16_t source_id{0};
  std::uint64_t session_id{0};
  std::int64_t first_sequence{0};
  std::int64_t last_sequence{0};
};

struct SequenceReport {
  SequenceStatus status{SequenceStatus::NotSequenced};
  std::size_t ready_count{0};
  std::int64_t expected_sequence{kUnavailableSequence};
  Gap gap{};
  ArqRequest arq{};

  bool accepted() const noexcept {
    return status == SequenceStatus::Emitted || status == SequenceStatus::SessionReset ||
           status == SequenceStatus::Buffered || status == SequenceStatus::NotSequenced;
  }
};

// The window accepts sequences in [expected, expected + capacity). A sequence
// already emitted or already buffered is a duplicate. Session changes discard
// the old window. No method in this class allocates after construction.
class SequenceReorder {
 public:
  SequenceReorder(std::size_t source_capacity, std::size_t window_capacity);

  SequenceReport push(const MarketEvent& event, std::span<MarketEvent> ready) noexcept;
  void reset(std::uint16_t source_id) noexcept;
  std::size_t buffered(std::uint16_t source_id) const noexcept;
  std::size_t source_count() const noexcept { return source_count_; }
  std::size_t window_capacity() const noexcept { return window_capacity_; }

 private:
  struct Slot {
    bool occupied{false};
    std::int64_t sequence{kUnavailableSequence};
    MarketEvent event{};
  };
  struct Source {
    explicit Source(std::size_t capacity);
    bool active{false};
    bool has_session{false};
    bool completed{false};
    std::uint16_t source_id{0};
    std::uint64_t session_id{0};
    std::int64_t expected{kUnavailableSequence};
    std::size_t buffered_count{0};
    std::vector<Slot> window;
  };

  Source* find_source(std::uint16_t source_id) noexcept;
  const Source* find_source(std::uint16_t source_id) const noexcept;
  Source* acquire_source(std::uint16_t source_id) noexcept;
  void clear_window(Source& source) noexcept;
  Slot& slot(Source& source, std::int64_t sequence) noexcept;
  const Slot& slot(const Source& source, std::int64_t sequence) const noexcept;
  void describe_gap(const Source& source, std::int64_t upper_bound, ArqReason reason,
                    SequenceReport& report) const noexcept;

  std::size_t window_capacity_;
  std::size_t source_count_{0};
  std::vector<Source> sources_;
};

enum class DivergenceField : std::uint32_t {
  None = 0,
  ExchangeTime = 1U << 0,
  LastPrice = 1U << 1,
  TradePrice = 1U << 2,
  TradeQuantity = 1U << 3,
  OrderPrice = 1U << 4,
  OrderQuantity = 1U << 5,
  Side = 1U << 6,
  Limits = 1U << 7,
  Depth = 1U << 8,
  Volume = 1U << 9,
  Turnover = 1U << 10,
  Action = 1U << 11,
  OrderReference = 1U << 12,
  State = 1U << 13,
};

constexpr DivergenceField operator|(DivergenceField lhs, DivergenceField rhs) {
  return static_cast<DivergenceField>(static_cast<std::uint32_t>(lhs) |
                                      static_cast<std::uint32_t>(rhs));
}
constexpr DivergenceField& operator|=(DivergenceField& lhs, DivergenceField rhs) {
  lhs = lhs | rhs;
  return lhs;
}

struct DivergenceConfig {
  std::int64_t max_time_skew_ns{0};
  bool compare_exchange_time{true};
};

enum class DivergenceStatus : std::uint8_t {
  NoDivergence = 0,
  Divergence = 1,
  CapacityExceeded = 2,
};

struct DivergenceReport {
  DivergenceStatus status{DivergenceStatus::NoDivergence};
  DivergenceField fields{DivergenceField::None};
  std::uint32_t instrument_id{0};
  EventKind kind{EventKind::Quote};
  std::uint16_t observed_source{0};
  std::uint16_t reference_source{0};
  std::int64_t observed_sequence{kUnavailableSequence};
  std::int64_t reference_sequence{kUnavailableSequence};

  bool divergent() const noexcept { return status == DivergenceStatus::Divergence; }
};

// Latest values are retained independently for each source and event kind. Only
// events for the same instrument and kind are compared.
class DivergenceDetector {
 public:
  DivergenceDetector(std::size_t instrument_capacity, std::size_t source_capacity,
                     DivergenceConfig config = {});
  DivergenceReport inspect(const MarketEvent& event) noexcept;
  void reset() noexcept;
  std::size_t instrument_count() const noexcept { return instrument_count_; }

 private:
  static constexpr std::size_t kKindCount = 7;
  struct SourceValues {
    bool active{false};
    std::uint16_t source_id{0};
    std::array<bool, kKindCount> valid{};
    std::array<MarketEvent, kKindCount> events{};
  };
  struct InstrumentValues {
    bool active{false};
    std::uint32_t instrument_id{0};
    std::vector<SourceValues> sources;
  };

  DivergenceField compare(const MarketEvent& observed,
                          const MarketEvent& reference) const noexcept;

  DivergenceConfig config_;
  std::size_t source_capacity_;
  std::size_t instrument_count_{0};
  std::vector<InstrumentValues> instruments_;
};

enum class ProcessStatus : std::uint8_t {
  Emitted = 0,
  Buffered = 1,
  Duplicate = 2,
  Rejected = 3,
  CapacityExceeded = 4,
  OutputFull = 5,
};

struct ProcessResult {
  ProcessStatus status{ProcessStatus::Rejected};
  ValidationResult validation{};
  SequenceReport sequence{};
  DivergenceReport divergence{};
  std::size_t emitted{0};
  std::size_t divergences{0};

  bool accepted() const noexcept {
    return status == ProcessStatus::Emitted || status == ProcessStatus::Buffered;
  }
};

struct PreprocessorConfig {
  ValidationConfig validation{};
  std::size_t source_capacity{8};
  std::size_t reorder_window{32};
  std::size_t instrument_capacity{64};
  DivergenceConfig divergence{};
};

// Validation and caller-time normalization happen before reordering, so a
// buffered event retains the time at which it entered preprocessing.
class Preprocessor {
 public:
  explicit Preprocessor(PreprocessorConfig config = {});

  ProcessResult process(const MarketEvent& input, std::int64_t preprocess_time_ns,
                        std::span<MarketEvent> output) noexcept;
  void reset_source(std::uint16_t source_id) noexcept { sequencer_.reset(source_id); }
  std::size_t buffered(std::uint16_t source_id) const noexcept {
    return sequencer_.buffered(source_id);
  }

 private:
  EventNormalizer normalizer_;
  SequenceReorder sequencer_;
  DivergenceDetector divergence_;
};

}  // namespace md::preprocess
