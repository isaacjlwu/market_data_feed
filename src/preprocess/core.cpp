#include "market/preprocess/core.h"

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>

namespace md::preprocess {
namespace {

bool valid_optional_time(std::int64_t value) {
  return value == kUnavailableSequence || value >= 0;
}

bool valid_side(Side side) {
  return side == Side::Buy || side == Side::Sell;
}

std::size_t kind_index(EventKind kind) {
  return static_cast<std::size_t>(kind);
}

}  // namespace

ValidationResult Validator::validate(const MarketEvent& event) const noexcept {
  ValidationResult result;
  auto reject = [&result](ValidationError error) { result.errors |= error; };

  if (event.price_scale == 0 || event.quantity_scale == 0 || event.amount_scale == 0) {
    reject(ValidationError::InvalidScale);
  }
  if (event.receive_time_ns < 0 || !valid_optional_time(event.exchange_time_ns) ||
      !valid_optional_time(event.send_mono_ns) ||
      !valid_optional_time(event.preprocess_time_ns) ||
      !valid_optional_time(event.dispatch_time_ns) ||
      !valid_optional_time(event.consume_time_ns)) {
    reject(ValidationError::InvalidTime);
  }
  if (config_.enforce_exchange_receive_order && event.exchange_time_ns >= 0 &&
      event.receive_time_ns >= 0 && event.exchange_time_ns > event.receive_time_ns) {
    reject(ValidationError::InvalidTime);
  }
  if (event.source_sequence < kUnavailableSequence ||
      (event.continuity == Continuity::Strict &&
       event.source_sequence == kUnavailableSequence)) {
    reject(ValidationError::InvalidSequence);
  }

  const std::array<std::int64_t, 9> prices{
      event.last_price,        event.open_price,        event.high_price,
      event.low_price,         event.pre_close_price,   event.upper_limit_price,
      event.lower_limit_price, event.trade_price,       event.order_price};
  for (const auto price : prices) {
    if (price < 0) {
      reject(ValidationError::InvalidPrice);
    }
  }
  if (event.upper_limit_price > 0 && event.lower_limit_price > 0 &&
      event.upper_limit_price < event.lower_limit_price) {
    reject(ValidationError::InvalidPrice);
  }
  if (event.total_volume < 0 || event.total_turnover < 0 || event.open_interest < 0 ||
      event.trade_quantity < 0 || event.order_quantity < 0) {
    reject(ValidationError::InvalidQuantity);
  }
  for (std::size_t i = 0; i < kMaxDepth; ++i) {
    if (event.bid_prices[i] < 0 || event.ask_prices[i] < 0) {
      reject(ValidationError::InvalidPrice);
    }
    if (event.bid_quantities[i] < 0 || event.ask_quantities[i] < 0) {
      reject(ValidationError::InvalidQuantity);
    }
  }
  for (const auto quantity : event.queue_volumes) {
    if (quantity < 0) {
      reject(ValidationError::InvalidQuantity);
    }
  }

  const bool instrument_event = event.kind == EventKind::Quote ||
                                event.kind == EventKind::Trade ||
                                event.kind == EventKind::OrderBookDelta ||
                                event.kind == EventKind::Order ||
                                event.kind == EventKind::InstrumentState;
  if (instrument_event && event.instrument_id == 0) {
    reject(ValidationError::InvalidInstrument);
  }

  switch (event.kind) {
    case EventKind::Quote: {
      if (event.depth > kMaxDepth) {
        reject(ValidationError::InvalidDepth);
      }
      const std::size_t depth = std::min<std::size_t>(event.depth, kMaxDepth);
      for (std::size_t i = 0; i < kMaxDepth; ++i) {
        const bool beyond_depth = i >= depth;
        if (beyond_depth && (event.bid_prices[i] != 0 || event.ask_prices[i] != 0 ||
                             event.bid_quantities[i] != 0 || event.ask_quantities[i] != 0)) {
          reject(ValidationError::InvalidDepth);
        }
        if ((event.bid_prices[i] == 0) != (event.bid_quantities[i] == 0) ||
            (event.ask_prices[i] == 0) != (event.ask_quantities[i] == 0)) {
          reject(i < depth ? ValidationError::InvalidQuantity : ValidationError::InvalidDepth);
        }
        if (i < depth && i > 0) {
          if ((event.bid_prices[i] > 0 && event.bid_prices[i - 1] > 0 &&
               event.bid_prices[i] >= event.bid_prices[i - 1]) ||
              (event.ask_prices[i] > 0 && event.ask_prices[i - 1] > 0 &&
               event.ask_prices[i] <= event.ask_prices[i - 1])) {
            reject(ValidationError::InvalidDepth);
          }
        }
      }
      if (config_.reject_crossed_book && depth > 0 && event.bid_prices[0] > 0 &&
          event.ask_prices[0] > 0 && event.bid_prices[0] >= event.ask_prices[0]) {
        reject(ValidationError::CrossedBook);
      }
      break;
    }
    case EventKind::Trade:
      if (event.order_action != OrderAction::Cancel) {
        if (event.trade_price <= 0) {
          reject(ValidationError::InvalidPrice);
        }
        if (event.trade_quantity <= 0) {
          reject(ValidationError::InvalidQuantity);
        }
      }
      break;
    case EventKind::OrderBookDelta:
      if (event.order_price <= 0) {
        reject(ValidationError::InvalidPrice);
      }
      if (!valid_side(event.side)) {
        reject(ValidationError::InvalidSide);
      }
      if (event.update_action != UpdateAction::New &&
          event.update_action != UpdateAction::Change &&
          event.update_action != UpdateAction::Delete) {
        reject(ValidationError::InvalidOrder);
      }
      break;
    case EventKind::Order:
      if (event.order_action == OrderAction::Add ||
          event.order_action == OrderAction::Replace) {
        if (event.order_price <= 0) {
          reject(ValidationError::InvalidPrice);
        }
        if (event.order_quantity <= 0) {
          reject(ValidationError::InvalidQuantity);
        }
        if (!valid_side(event.side) && event.order_action == OrderAction::Add) {
          reject(ValidationError::InvalidSide);
        }
      } else if (event.order_action == OrderAction::Execute ||
                 event.order_action == OrderAction::Cancel) {
        if (event.order_quantity <= 0) {
          reject(ValidationError::InvalidQuantity);
        }
      } else if (event.order_action != OrderAction::Delete) {
        reject(ValidationError::InvalidOrder);
      }
      break;
    case EventKind::InstrumentState:
    case EventKind::Session:
    case EventKind::Heartbeat:
      break;
    default:
      reject(ValidationError::InvalidOrder);
      break;
  }
  return result;
}

NormalizationResult EventNormalizer::normalize(const MarketEvent& input,
                                               std::int64_t preprocess_time_ns,
                                               MarketEvent& output) const noexcept {
  auto validation = validator_.validate(input);
  if (preprocess_time_ns < 0) {
    validation.errors |= ValidationError::InvalidTime;
  }
  if (!validation.accepted()) {
    return {false, static_cast<std::uint32_t>(validation.errors)};
  }
  output = input;
  output.preprocess_time_ns = preprocess_time_ns;
  return {};
}

SequenceReorder::Source::Source(std::size_t capacity) : window(capacity) {}

SequenceReorder::SequenceReorder(std::size_t source_capacity, std::size_t window_capacity)
    : window_capacity_(window_capacity) {
  if (source_capacity == 0 || window_capacity == 0) {
    throw std::invalid_argument("sequence capacities must be positive");
  }
  sources_.reserve(source_capacity);
  for (std::size_t i = 0; i < source_capacity; ++i) {
    sources_.emplace_back(window_capacity);
  }
}

SequenceReorder::Source* SequenceReorder::find_source(std::uint16_t source_id) noexcept {
  for (auto& source : sources_) {
    if (source.active && source.source_id == source_id) {
      return &source;
    }
  }
  return nullptr;
}

const SequenceReorder::Source* SequenceReorder::find_source(
    std::uint16_t source_id) const noexcept {
  for (const auto& source : sources_) {
    if (source.active && source.source_id == source_id) {
      return &source;
    }
  }
  return nullptr;
}

SequenceReorder::Source* SequenceReorder::acquire_source(std::uint16_t source_id) noexcept {
  if (auto* existing = find_source(source_id)) {
    return existing;
  }
  for (auto& source : sources_) {
    if (!source.active) {
      source.active = true;
      source.source_id = source_id;
      source.has_session = false;
      clear_window(source);
      ++source_count_;
      return &source;
    }
  }
  return nullptr;
}

void SequenceReorder::clear_window(Source& source) noexcept {
  for (auto& entry : source.window) {
    entry.occupied = false;
    entry.sequence = kUnavailableSequence;
  }
  source.buffered_count = 0;
  source.expected = kUnavailableSequence;
  source.completed = false;
}

SequenceReorder::Slot& SequenceReorder::slot(Source& source,
                                             std::int64_t sequence) noexcept {
  const auto index = static_cast<std::size_t>(static_cast<std::uint64_t>(sequence) %
                                              window_capacity_);
  return source.window[index];
}

const SequenceReorder::Slot& SequenceReorder::slot(const Source& source,
                                                   std::int64_t sequence) const noexcept {
  const auto index = static_cast<std::size_t>(static_cast<std::uint64_t>(sequence) %
                                              window_capacity_);
  return source.window[index];
}

void SequenceReorder::describe_gap(const Source& source, std::int64_t upper_bound,
                                   ArqReason reason, SequenceReport& report) const noexcept {
  if (source.expected < 0 || source.completed) {
    return;
  }
  std::int64_t last = kUnavailableSequence;
  for (std::size_t distance = 1; distance < window_capacity_; ++distance) {
    if (source.expected > std::numeric_limits<std::int64_t>::max() -
                              static_cast<std::int64_t>(distance)) {
      break;
    }
    const auto sequence = source.expected + static_cast<std::int64_t>(distance);
    const auto& entry = slot(source, sequence);
    if (entry.occupied) {
      last = sequence - 1;
      break;
    }
    if (upper_bound >= 0 && sequence >= upper_bound) {
      break;
    }
  }
  if (last == kUnavailableSequence && upper_bound > source.expected) {
    last = upper_bound - 1;
  }
  if (last == kUnavailableSequence || last < source.expected) {
    return;
  }
  report.gap = {true, source.source_id, source.session_id, source.expected, last};
  report.arq = {true, reason, source.source_id, source.session_id, source.expected, last};
}

SequenceReport SequenceReorder::push(const MarketEvent& event,
                                     std::span<MarketEvent> ready) noexcept {
  SequenceReport report;
  report.expected_sequence = kUnavailableSequence;
  if (event.source_sequence < 0) {
    report.status = SequenceStatus::MissingSequence;
    return report;
  }

  auto* source = find_source(event.source_id);
  if (source == nullptr && ready.empty()) {
    report.status = SequenceStatus::OutputFull;
    return report;
  }
  const bool new_source = source == nullptr;
  if (new_source) {
    source = acquire_source(event.source_id);
    if (source == nullptr) {
      report.status = SequenceStatus::SourceCapacity;
      return report;
    }
  }

  const bool new_session = !source->has_session || source->session_id != event.session_id;
  if (new_session) {
    if (ready.empty()) {
      report.status = SequenceStatus::OutputFull;
      return report;
    }
    const bool had_session = source->has_session;
    clear_window(*source);
    source->has_session = true;
    source->session_id = event.session_id;
    ready[0] = event;
    report.ready_count = 1;
    report.status = had_session ? SequenceStatus::SessionReset : SequenceStatus::Emitted;
    if (event.source_sequence == std::numeric_limits<std::int64_t>::max()) {
      source->completed = true;
      source->expected = event.source_sequence;
    } else {
      source->expected = event.source_sequence + 1;
    }
    report.expected_sequence = source->expected;
    return report;
  }

  report.expected_sequence = source->expected;
  const auto sequence = event.source_sequence;
  if (source->completed || sequence < source->expected) {
    report.status = SequenceStatus::Duplicate;
    return report;
  }

  if (sequence == source->expected) {
    std::size_t needed = 1;
    if (sequence != std::numeric_limits<std::int64_t>::max()) {
      auto next = sequence + 1;
      while (next > sequence) {
        const auto& entry = slot(*source, next);
        if (!entry.occupied) {
          break;
        }
        ++needed;
        if (next == std::numeric_limits<std::int64_t>::max()) {
          break;
        }
        ++next;
      }
    }
    if (ready.size() < needed) {
      report.status = SequenceStatus::OutputFull;
      return report;
    }

    ready[0] = event;
    std::size_t emitted = 1;
    if (source->expected == std::numeric_limits<std::int64_t>::max()) {
      source->completed = true;
    } else {
      ++source->expected;
    }
    while (!source->completed) {
      auto& entry = slot(*source, source->expected);
      if (!entry.occupied) {
        break;
      }
      ready[emitted++] = entry.event;
      entry.occupied = false;
      entry.sequence = kUnavailableSequence;
      --source->buffered_count;
      if (source->expected == std::numeric_limits<std::int64_t>::max()) {
        source->completed = true;
      } else {
        ++source->expected;
      }
    }
    report.ready_count = emitted;
    report.expected_sequence = source->expected;
    report.status = SequenceStatus::Emitted;
    if (source->buffered_count != 0) {
      describe_gap(*source, kUnavailableSequence, ArqReason::GapDetected, report);
    }
    return report;
  }

  const auto distance = static_cast<std::uint64_t>(sequence - source->expected);
  if (distance >= window_capacity_) {
    report.status = SequenceStatus::WindowOverflow;
    describe_gap(*source, sequence, ArqReason::WindowOverflow, report);
    return report;
  }
  auto& entry = slot(*source, sequence);
  if (entry.occupied) {
    report.status = SequenceStatus::Duplicate;
    return report;
  }
  entry.occupied = true;
  entry.sequence = sequence;
  entry.event = event;
  ++source->buffered_count;
  report.status = SequenceStatus::Buffered;
  describe_gap(*source, sequence, ArqReason::GapDetected, report);
  return report;
}

void SequenceReorder::reset(std::uint16_t source_id) noexcept {
  if (auto* source = find_source(source_id)) {
    clear_window(*source);
    source->active = false;
    source->has_session = false;
    --source_count_;
  }
}

std::size_t SequenceReorder::buffered(std::uint16_t source_id) const noexcept {
  const auto* source = find_source(source_id);
  return source == nullptr ? 0 : source->buffered_count;
}

DivergenceDetector::DivergenceDetector(std::size_t instrument_capacity,
                                       std::size_t source_capacity,
                                       DivergenceConfig config)
    : config_(config), source_capacity_(source_capacity) {
  if (instrument_capacity == 0 || source_capacity == 0 || config.max_time_skew_ns < 0) {
    throw std::invalid_argument("invalid divergence detector configuration");
  }
  instruments_.resize(instrument_capacity);
  for (auto& instrument : instruments_) {
    instrument.sources.resize(source_capacity);
  }
}

DivergenceField DivergenceDetector::compare(const MarketEvent& observed,
                                            const MarketEvent& reference) const noexcept {
  DivergenceField fields = DivergenceField::None;
  auto different = [&fields](bool unequal, DivergenceField field) {
    if (unequal) {
      fields |= field;
    }
  };

  if (config_.compare_exchange_time) {
    bool unequal = (observed.exchange_time_ns >= 0) != (reference.exchange_time_ns >= 0);
    if (observed.exchange_time_ns >= 0 && reference.exchange_time_ns >= 0) {
      const auto observed_time = static_cast<std::uint64_t>(observed.exchange_time_ns);
      const auto reference_time = static_cast<std::uint64_t>(reference.exchange_time_ns);
      const auto difference = observed_time >= reference_time
                                  ? observed_time - reference_time
                                  : reference_time - observed_time;
      unequal = difference > static_cast<std::uint64_t>(config_.max_time_skew_ns);
    }
    different(unequal, DivergenceField::ExchangeTime);
  }

  switch (observed.kind) {
    case EventKind::Quote:
      different(observed.last_price != reference.last_price ||
                    observed.open_price != reference.open_price ||
                    observed.high_price != reference.high_price ||
                    observed.low_price != reference.low_price ||
                    observed.pre_close_price != reference.pre_close_price,
                DivergenceField::LastPrice);
      different(observed.upper_limit_price != reference.upper_limit_price ||
                    observed.lower_limit_price != reference.lower_limit_price,
                DivergenceField::Limits);
      different(observed.total_volume != reference.total_volume, DivergenceField::Volume);
      different(observed.total_turnover != reference.total_turnover,
                DivergenceField::Turnover);
      different(observed.depth != reference.depth || observed.bid_prices != reference.bid_prices ||
                    observed.ask_prices != reference.ask_prices ||
                    observed.bid_quantities != reference.bid_quantities ||
                    observed.ask_quantities != reference.ask_quantities,
                DivergenceField::Depth);
      break;
    case EventKind::Trade:
      different(observed.trade_price != reference.trade_price, DivergenceField::TradePrice);
      different(observed.trade_quantity != reference.trade_quantity,
                DivergenceField::TradeQuantity);
      different(observed.side != reference.side, DivergenceField::Side);
      different(observed.order_reference != reference.order_reference ||
                    observed.bid_order_reference != reference.bid_order_reference ||
                    observed.ask_order_reference != reference.ask_order_reference ||
                    observed.tracking_number != reference.tracking_number,
                DivergenceField::OrderReference);
      break;
    case EventKind::Order:
    case EventKind::OrderBookDelta:
      different(observed.order_price != reference.order_price, DivergenceField::OrderPrice);
      different(observed.order_quantity != reference.order_quantity,
                DivergenceField::OrderQuantity);
      different(observed.side != reference.side, DivergenceField::Side);
      different(observed.order_action != reference.order_action ||
                    observed.update_action != reference.update_action,
                DivergenceField::Action);
      different(observed.order_reference != reference.order_reference ||
                    observed.new_order_reference != reference.new_order_reference,
                DivergenceField::OrderReference);
      break;
    case EventKind::InstrumentState:
      different(observed.state_code != reference.state_code ||
                    observed.entry_type != reference.entry_type ||
                    !std::equal(std::begin(observed.flags_code), std::end(observed.flags_code),
                                std::begin(reference.flags_code)),
                DivergenceField::State);
      different(observed.upper_limit_price != reference.upper_limit_price ||
                    observed.lower_limit_price != reference.lower_limit_price,
                DivergenceField::Limits);
      break;
    case EventKind::Session:
      different(observed.session_state != reference.session_state ||
                    observed.state_code != reference.state_code,
                DivergenceField::State);
      break;
    case EventKind::Heartbeat:
      break;
    default:
      break;
  }
  return fields;
}

DivergenceReport DivergenceDetector::inspect(const MarketEvent& event) noexcept {
  DivergenceReport report;
  report.instrument_id = event.instrument_id;
  report.kind = event.kind;
  report.observed_source = event.source_id;
  report.observed_sequence = event.source_sequence;
  const auto kind = kind_index(event.kind);
  if (kind >= kKindCount) {
    report.status = DivergenceStatus::CapacityExceeded;
    return report;
  }

  InstrumentValues* instrument = nullptr;
  InstrumentValues* free_instrument = nullptr;
  for (auto& candidate : instruments_) {
    if (candidate.active && candidate.instrument_id == event.instrument_id) {
      instrument = &candidate;
      break;
    }
    if (!candidate.active && free_instrument == nullptr) {
      free_instrument = &candidate;
    }
  }
  const bool new_instrument = instrument == nullptr;
  if (new_instrument) {
    instrument = free_instrument;
  }
  if (instrument == nullptr) {
    report.status = DivergenceStatus::CapacityExceeded;
    return report;
  }

  SourceValues* source = nullptr;
  SourceValues* free_source = nullptr;
  for (auto& candidate : instrument->sources) {
    if (candidate.active && candidate.source_id == event.source_id) {
      source = &candidate;
      break;
    }
    if (!candidate.active && free_source == nullptr) {
      free_source = &candidate;
    }
  }
  if (source == nullptr) {
    source = free_source;
  }
  if (source == nullptr) {
    report.status = DivergenceStatus::CapacityExceeded;
    return report;
  }

  for (const auto& other : instrument->sources) {
    if (!other.active || other.source_id == event.source_id || !other.valid[kind]) {
      continue;
    }
    const auto fields = compare(event, other.events[kind]);
    if (fields != DivergenceField::None) {
      report.status = DivergenceStatus::Divergence;
      report.fields = fields;
      report.reference_source = other.source_id;
      report.reference_sequence = other.events[kind].source_sequence;
      break;
    }
  }

  if (new_instrument) {
    instrument->active = true;
    instrument->instrument_id = event.instrument_id;
    ++instrument_count_;
  }
  if (!source->active) {
    source->active = true;
    source->source_id = event.source_id;
  }
  source->events[kind] = event;
  source->valid[kind] = true;
  return report;
}

void DivergenceDetector::reset() noexcept {
  for (auto& instrument : instruments_) {
    instrument.active = false;
    instrument.instrument_id = 0;
    for (auto& source : instrument.sources) {
      source.active = false;
      source.source_id = 0;
      source.valid.fill(false);
    }
  }
  instrument_count_ = 0;
}

Preprocessor::Preprocessor(PreprocessorConfig config)
    : normalizer_(config.validation),
      sequencer_(config.source_capacity, config.reorder_window),
      divergence_(config.instrument_capacity, config.source_capacity, config.divergence) {}

ProcessResult Preprocessor::process(const MarketEvent& input,
                                    std::int64_t preprocess_time_ns,
                                    std::span<MarketEvent> output) noexcept {
  ProcessResult result;
  MarketEvent normalized;
  const auto normalized_result = normalizer_.normalize(input, preprocess_time_ns, normalized);
  result.validation.errors = static_cast<ValidationError>(normalized_result.error_code);
  if (!normalized_result.accepted) {
    result.status = ProcessStatus::Rejected;
    return result;
  }

  if (input.source_sequence == kUnavailableSequence &&
      input.continuity != Continuity::Strict) {
    if (output.empty()) {
      result.status = ProcessStatus::OutputFull;
      result.sequence.status = SequenceStatus::OutputFull;
      return result;
    }
    output[0] = normalized;
    result.status = ProcessStatus::Emitted;
    result.emitted = 1;
    result.sequence.status = SequenceStatus::NotSequenced;
    result.sequence.ready_count = 1;
  } else {
    result.sequence = sequencer_.push(normalized, output);
    result.emitted = result.sequence.ready_count;
    switch (result.sequence.status) {
      case SequenceStatus::Emitted:
      case SequenceStatus::SessionReset:
        result.status = ProcessStatus::Emitted;
        break;
      case SequenceStatus::Buffered:
        result.status = ProcessStatus::Buffered;
        break;
      case SequenceStatus::Duplicate:
        result.status = ProcessStatus::Duplicate;
        break;
      case SequenceStatus::OutputFull:
        result.status = ProcessStatus::OutputFull;
        break;
      case SequenceStatus::SourceCapacity:
      case SequenceStatus::WindowOverflow:
        result.status = ProcessStatus::CapacityExceeded;
        break;
      case SequenceStatus::MissingSequence:
      case SequenceStatus::NotSequenced:
        result.status = ProcessStatus::Rejected;
        break;
    }
    if (!result.sequence.accepted()) {
      return result;
    }
  }

  bool retained_divergence = false;
  for (std::size_t i = 0; i < result.emitted; ++i) {
    const auto divergence = divergence_.inspect(output[i]);
    if (divergence.divergent()) {
      ++result.divergences;
    }
    if (!retained_divergence || divergence.divergent()) {
      result.divergence = divergence;
    }
    retained_divergence = retained_divergence || divergence.divergent();
  }
  return result;
}

}  // namespace md::preprocess
