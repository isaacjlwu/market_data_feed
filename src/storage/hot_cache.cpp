#include "market/storage/hot_cache.h"

#include <algorithm>
#include <functional>
#include <stdexcept>

namespace md::storage {

std::int64_t event_time_ns(const MarketEvent& event) noexcept {
  return event.exchange_time_ns == kUnavailableSequence
             ? event.receive_time_ns
             : event.exchange_time_ns;
}

HotCache::HotCache(HotCacheConfig config) : config_(config) {
  if (config_.event_capacity == 0 || config_.instrument_capacity == 0) {
    throw std::invalid_argument("hot cache capacities must be positive");
  }
  if (config_.retention_ns < 0) {
    throw std::invalid_argument("hot cache retention cannot be negative");
  }
  if (config_.instrument_capacity >
      (std::numeric_limits<std::size_t>::max)() / 2) {
    throw std::length_error("hot cache instrument capacity is too large");
  }
  events_.resize(config_.event_capacity);
  instruments_.resize(config_.instrument_capacity * 2);
}

HotCache::HotCache(std::size_t event_capacity, std::int64_t retention_ns,
                   std::size_t instrument_capacity)
    : HotCache(HotCacheConfig{event_capacity, instrument_capacity, retention_ns}) {}

const MarketEvent& HotCache::at(std::size_t index) const noexcept {
  return events_[(head_ + index) % events_.size()];
}

std::uint64_t HotCache::oldest_sequence() const noexcept {
  return size_ == 0 ? 0 : at(0).local_sequence;
}

std::uint64_t HotCache::newest_sequence() const noexcept {
  return size_ == 0 ? 0 : at(size_ - 1).local_sequence;
}

const HotCache::InstrumentSlot* HotCache::find_instrument(
    std::uint32_t instrument_id) const noexcept {
  const std::size_t start =
      std::hash<std::uint32_t>{}(instrument_id) % instruments_.size();
  for (std::size_t probe = 0; probe < instruments_.size(); ++probe) {
    const auto& slot = instruments_[(start + probe) % instruments_.size()];
    if (!slot.occupied) {
      return nullptr;
    }
    if (slot.instrument_id == instrument_id) {
      return &slot;
    }
  }
  return nullptr;
}

HotCache::InstrumentSlot* HotCache::acquire_instrument(
    std::uint32_t instrument_id) noexcept {
  const std::size_t start =
      std::hash<std::uint32_t>{}(instrument_id) % instruments_.size();
  for (std::size_t probe = 0; probe < instruments_.size(); ++probe) {
    auto& slot = instruments_[(start + probe) % instruments_.size()];
    if (slot.occupied && slot.instrument_id == instrument_id) {
      return &slot;
    }
    if (!slot.occupied) {
      if (instrument_count_ == config_.instrument_capacity) {
        return nullptr;
      }
      slot.occupied = true;
      slot.instrument_id = instrument_id;
      ++instrument_count_;
      return &slot;
    }
  }
  return nullptr;
}

bool HotCache::publish(const MarketEvent& event) noexcept {
  if (event.local_sequence == 0 ||
      (size_ != 0 && event.local_sequence <= newest_sequence())) {
    ++stats_.rejected;
    return false;
  }

  const bool needs_instrument = event.kind == EventKind::Quote ||
                                event.kind == EventKind::Trade ||
                                event.kind == EventKind::OrderBookDelta;
  InstrumentSlot* instrument = nullptr;
  if (needs_instrument) {
    instrument = acquire_instrument(event.instrument_id);
    if (instrument == nullptr) {
      ++stats_.rejected;
      return false;
    }
  }

  if (size_ == events_.size()) {
    head_ = (head_ + 1) % events_.size();
    --size_;
    ++stats_.evicted_by_capacity;
  }
  const std::size_t tail = (head_ + size_) % events_.size();
  events_[tail] = event;
  ++size_;

  if (config_.retention_ns > 0) {
    const auto newest_time = event.receive_time_ns;
    const auto cutoff = newest_time < (std::numeric_limits<std::int64_t>::min)() +
                                            config_.retention_ns
                            ? (std::numeric_limits<std::int64_t>::min)()
                            : newest_time - config_.retention_ns;
    while (size_ != 0 && at(0).receive_time_ns < cutoff) {
      head_ = (head_ + 1) % events_.size();
      --size_;
      ++stats_.evicted_by_time;
    }
  }

  if (instrument != nullptr) {
    if (event.kind == EventKind::Quote) {
      instrument->quote = event;
      instrument->quote_valid = true;
    } else if (event.kind == EventKind::Trade) {
      instrument->trade = event;
      instrument->trade_valid = true;
    } else {
      instrument->order_book = event;
      instrument->order_book_valid = true;
    }
  }
  ++stats_.published;
  return true;
}

const MarketEvent* HotCache::find_sequence(std::uint64_t sequence) const noexcept {
  for (std::size_t index = 0; index < size_; ++index) {
    const auto& event = at(index);
    if (event.local_sequence == sequence) {
      return &event;
    }
    if (event.local_sequence > sequence) {
      break;
    }
  }
  return nullptr;
}

const MarketEvent* HotCache::latest_quote(std::uint32_t instrument_id) const noexcept {
  const auto* slot = find_instrument(instrument_id);
  return slot != nullptr && slot->quote_valid ? &slot->quote : nullptr;
}

const MarketEvent* HotCache::latest_trade(std::uint32_t instrument_id) const noexcept {
  const auto* slot = find_instrument(instrument_id);
  return slot != nullptr && slot->trade_valid ? &slot->trade : nullptr;
}

const MarketEvent* HotCache::latest_order_book(
    std::uint32_t instrument_id) const noexcept {
  const auto* slot = find_instrument(instrument_id);
  return slot != nullptr && slot->order_book_valid ? &slot->order_book : nullptr;
}

std::vector<MarketEvent> HotCache::read_sequence_range(std::uint64_t first,
                                                       std::uint64_t last) const {
  std::vector<MarketEvent> result;
  if (first > last || size_ == 0 || first > newest_sequence() ||
      last < oldest_sequence()) {
    return result;
  }
  result.reserve(size_);
  for (std::size_t index = 0; index < size_; ++index) {
    const auto& event = at(index);
    if (event.local_sequence >= first && event.local_sequence <= last) {
      result.push_back(event);
    }
  }
  return result;
}

std::vector<MarketEvent> HotCache::read_time_range(std::int64_t first,
                                                   std::int64_t last) const {
  std::vector<MarketEvent> result;
  if (first > last) {
    return result;
  }
  result.reserve(size_);
  for (std::size_t index = 0; index < size_; ++index) {
    const auto& event = at(index);
    const auto timestamp = event_time_ns(event);
    if (timestamp >= first && timestamp <= last) {
      result.push_back(event);
    }
  }
  return result;
}

std::vector<MarketEvent> HotCache::read_instrument_range(
    std::uint32_t instrument_id, std::uint64_t first_sequence,
    std::uint64_t last_sequence) const {
  std::vector<MarketEvent> result;
  if (first_sequence > last_sequence) {
    return result;
  }
  result.reserve(size_);
  for (std::size_t index = 0; index < size_; ++index) {
    const auto& event = at(index);
    if (event.instrument_id == instrument_id &&
        event.local_sequence >= first_sequence &&
        event.local_sequence <= last_sequence) {
      result.push_back(event);
    }
  }
  return result;
}

CatchUpResult HotCache::catch_up(std::uint64_t acknowledged_sequence,
                                 std::size_t max_events) const {
  return catch_up_impl(acknowledged_sequence, false, 0, max_events);
}

CatchUpResult HotCache::catch_up_instrument(
    std::uint32_t instrument_id, std::uint64_t acknowledged_sequence,
    std::size_t max_events) const {
  return catch_up_impl(acknowledged_sequence, true, instrument_id, max_events);
}

CatchUpResult HotCache::catch_up_impl(std::uint64_t acknowledged_sequence,
                                      bool filter_instrument,
                                      std::uint32_t instrument_id,
                                      std::size_t max_events) const {
  CatchUpResult result;
  result.next_sequence = acknowledged_sequence ==
                                 (std::numeric_limits<std::uint64_t>::max)()
                             ? acknowledged_sequence
                             : acknowledged_sequence + 1;
  if (size_ == 0) {
    return result;
  }
  const auto oldest = oldest_sequence();
  result.gap = acknowledged_sequence < oldest &&
               oldest - acknowledged_sequence > 1;
  result.events.reserve(std::min(size_, max_events));
  for (std::size_t index = 0; index < size_; ++index) {
    const auto& event = at(index);
    if (event.local_sequence <= acknowledged_sequence ||
        (filter_instrument && event.instrument_id != instrument_id)) {
      continue;
    }
    if (result.events.size() == max_events) {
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
  return result;
}

}  // namespace md::storage
