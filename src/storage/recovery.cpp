#include "market/storage/recovery.h"

#include <algorithm>
#include <array>
#include <iterator>
#include <type_traits>
#include <string_view>
#include <utility>

namespace md::storage {
namespace {

constexpr std::uint64_t kFnvOffset = 1469598103934665603ULL;
constexpr std::uint64_t kFnvPrime = 1099511628211ULL;

template <typename T>
void hash_value(std::uint64_t& hash, T value) noexcept {
  if constexpr (std::is_enum_v<T>) {
    using Underlying = std::underlying_type_t<T>;
    hash_value(hash, static_cast<Underlying>(value));
  } else {
    using Unsigned = std::make_unsigned_t<T>;
    Unsigned bits = static_cast<Unsigned>(value);
    for (std::size_t index = 0; index < sizeof(T); ++index) {
      hash ^= static_cast<std::uint8_t>(bits & 0xffU);
      hash *= kFnvPrime;
      bits = static_cast<Unsigned>(bits >> 8U);
    }
  }
}

#define MD_EVENT_FIELDS(F)                  \
  F(protocol)                               \
  F(kind)                                   \
  F(continuity)                             \
  F(session_state)                          \
  F(source_id)                              \
  F(flags)                                  \
  F(instrument_id)                          \
  F(channel_id)                             \
  F(price_scale)                            \
  F(quantity_scale)                         \
  F(amount_scale)                           \
  F(session_id)                             \
  F(local_sequence)                         \
  F(source_sequence)                        \
  F(exchange_time_ns)                       \
  F(receive_time_ns)                        \
  F(send_mono_ns)                           \
  F(preprocess_time_ns)                     \
  F(dispatch_time_ns)                       \
  F(consume_time_ns)                        \
  F(record_offset)                          \
  F(record_index)                           \
  F(last_price)                             \
  F(open_price)                             \
  F(high_price)                             \
  F(low_price)                              \
  F(pre_close_price)                        \
  F(upper_limit_price)                      \
  F(lower_limit_price)                      \
  F(total_volume)                           \
  F(total_turnover)                         \
  F(open_interest)                          \
  F(depth)                                  \
  F(side)                                   \
  F(order_action)                           \
  F(update_action)                          \
  F(trade_price)                            \
  F(trade_quantity)                         \
  F(order_price)                            \
  F(order_quantity)                         \
  F(order_reference)                        \
  F(new_order_reference)                    \
  F(bid_order_reference)                    \
  F(ask_order_reference)                    \
  F(tracking_number)                        \
  F(stock_locate)                           \
  F(state_code)                             \
  F(entry_type)

#define MD_EVENT_ARRAY_FIELDS(F) \
  F(bid_prices)                  \
  F(ask_prices)                  \
  F(bid_quantities)              \
  F(ask_quantities)              \
  F(queue_volumes)               \
  F(flags_code)

void append_field_name(std::vector<FieldDifference>& differences,
                       std::string_view field, std::size_t index) {
  differences.push_back(
      FieldDifference{std::string(field) + "[" + std::to_string(index) + "]"});
}

template <typename Left, typename Right>
void compare_array(std::vector<FieldDifference>& differences,
                   std::string_view field, const Left& left, const Right& right) {
  for (std::size_t index = 0; index < std::size(left); ++index) {
    if (left[index] != right[index]) {
      append_field_name(differences, field, index);
    }
  }
}

}  // namespace

MarketEvent normalized_event(const MarketEvent& event) noexcept {
  MarketEvent normalized = event;
  normalized.send_mono_ns = kUnavailableSequence;
  normalized.preprocess_time_ns = kUnavailableSequence;
  normalized.dispatch_time_ns = kUnavailableSequence;
  normalized.consume_time_ns = kUnavailableSequence;
  normalized.record_offset = 0;
  normalized.record_index = 0;
  return normalized;
}

std::uint64_t normalized_hash(const MarketEvent& input) noexcept {
  const MarketEvent event = normalized_event(input);
  std::uint64_t hash = kFnvOffset;
#define MD_HASH_FIELD(field) hash_value(hash, event.field);
  MD_EVENT_FIELDS(MD_HASH_FIELD)
#undef MD_HASH_FIELD
#define MD_HASH_ARRAY(field)                  \
  for (const auto value : event.field) {      \
    hash_value(hash, value);                  \
  }
  MD_EVENT_ARRAY_FIELDS(MD_HASH_ARRAY)
#undef MD_HASH_ARRAY
  return hash;
}

std::uint64_t normalized_hash(std::span<const MarketEvent> events) noexcept {
  std::uint64_t hash = kFnvOffset;
  hash_value(hash, static_cast<std::uint64_t>(events.size()));
  for (const auto& event : events) {
    hash_value(hash, normalized_hash(event));
  }
  return hash;
}

EventComparison compare_normalized(const MarketEvent& live,
                                   const MarketEvent& replayed) {
  const MarketEvent left = normalized_event(live);
  const MarketEvent right = normalized_event(replayed);
  EventComparison result;
#define MD_COMPARE_FIELD(field)                     \
  if (left.field != right.field) {                  \
    result.differences.push_back(FieldDifference{   \
        std::string{#field}});                      \
  }
  MD_EVENT_FIELDS(MD_COMPARE_FIELD)
#undef MD_COMPARE_FIELD
#define MD_COMPARE_ARRAY(field) \
  compare_array(result.differences, #field, left.field, right.field);
  MD_EVENT_ARRAY_FIELDS(MD_COMPARE_ARRAY)
#undef MD_COMPARE_ARRAY
  return result;
}

RecoveryPlanner::RecoveryPlanner(std::filesystem::path journal_path)
    : journal_path_(std::move(journal_path)) {}

RecoveryPlanner::RecoveryPlanner(std::filesystem::path journal_path,
                                 std::filesystem::path snapshot_path)
    : journal_path_(std::move(journal_path)),
      snapshot_(AsyncJournal::load_snapshot(snapshot_path)),
      has_snapshot_(true) {}

RecoveryPlanner::RecoveryPlanner(std::filesystem::path journal_path,
                                 Snapshot snapshot)
    : journal_path_(std::move(journal_path)),
      snapshot_(std::move(snapshot)),
      has_snapshot_(true) {}

RecoveryPlan RecoveryPlanner::plan(const ReplayRequest& request) const {
  return plan_after_ack(0, request);
}

RecoveryPlan RecoveryPlanner::plan_after_ack(
    std::uint64_t acknowledged_sequence, const ReplayRequest& request) const {
  RecoveryPlan result;
  result.request = request;
  const auto requested_first = request.from_sequence == 0 ? 1 : request.from_sequence;
  const auto after_ack = acknowledged_sequence ==
                                 (std::numeric_limits<std::uint64_t>::max)()
                             ? acknowledged_sequence
                             : acknowledged_sequence + 1;
  result.from_sequence = std::max(requested_first, after_ack);
  // A nonzero ACK is a replay cursor, not proof that every event before a newer
  // snapshot reached the downstream. Never let a snapshot hide those increments.
  result.use_snapshot = has_snapshot_ && acknowledged_sequence == 0;
  if (result.use_snapshot) {
    if (snapshot_.last_local_sequence ==
        (std::numeric_limits<std::uint64_t>::max)()) {
      throw std::overflow_error("snapshot sequence exhausted");
    }
    result.snapshot = snapshot_;
    result.scan_sequence = snapshot_.last_local_sequence + 1;
    result.snapshot_sequence = snapshot_.last_local_sequence;
    result.from_sequence = std::max(result.from_sequence, result.scan_sequence);
  } else {
    result.scan_sequence = result.from_sequence;
  }
  result.request.from_sequence = result.from_sequence;
  return result;
}

RecoveryReader::RecoveryReader(std::filesystem::path journal_path)
    : journal_path_(std::move(journal_path)) {}

RecoveryResult RecoveryReader::read(const RecoveryPlan& plan) const {
  const auto replay = AsyncJournal::replay(
      journal_path_, plan.scan_sequence, plan.use_snapshot ? &plan.snapshot : nullptr);
  RecoveryResult result;
  result.recovery = replay.recovery;
  result.snapshot_sequence =
      plan.use_snapshot ? plan.snapshot.last_local_sequence : 0;
  result.scanned_through_sequence = replay.recovery.last_local_sequence;
  result.next_sequence = plan.from_sequence;

  for (const auto& event : replay.events) {
    const auto timestamp = event_time_ns(event);
    const bool matches = event.local_sequence >= plan.from_sequence &&
                         event.local_sequence <= plan.request.to_sequence &&
                         timestamp >= plan.request.from_time_ns &&
                         timestamp <= plan.request.to_time_ns &&
                         (!plan.request.instrument_id.has_value() ||
                          event.instrument_id == *plan.request.instrument_id);
    if (!matches) {
      continue;
    }
    if (result.events.size() == plan.request.max_events) {
      result.has_more = true;
      break;
    }
    result.events.push_back(event);
  }
  if (!result.events.empty()) {
    const auto last = result.events.back().local_sequence;
    result.next_sequence = last == (std::numeric_limits<std::uint64_t>::max)()
                               ? last
                               : last + 1;
  }
  for (const auto& quote : replay.latest_quotes) {
    if (!plan.request.instrument_id.has_value() ||
        quote.instrument_id == *plan.request.instrument_id) {
      result.latest_quotes.push_back(quote);
    }
  }
  result.normalized_hash = md::storage::normalized_hash(result.events);
  return result;
}

}  // namespace md::storage
