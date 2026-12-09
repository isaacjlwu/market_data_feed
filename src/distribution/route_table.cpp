#include "market/distribution/route_table.h"

#include <bit>
#include <limits>
#include <stdexcept>
#include <thread>
#include <utility>

namespace md::distribution {

namespace {

constexpr std::uint32_t kNoSector = std::numeric_limits<std::uint32_t>::max();

std::size_t checked_table_size(std::uint32_t maximum, std::size_t dimensions) {
  if (maximum == std::numeric_limits<std::uint32_t>::max()) {
    throw std::length_error("route table maximum is too large");
  }
  const std::size_t count = static_cast<std::size_t>(maximum) + 1;
  if (count > std::numeric_limits<std::size_t>::max() / dimensions) {
    throw std::length_error("route table size overflows size_t");
  }
  return count * dimensions;
}

}  // namespace

void RouteTable::configure(const RouteDefinition& definition) {
  const RouteLimits& limits = definition.limits;
  if (limits.max_source_id > std::numeric_limits<std::uint16_t>::max()) {
    throw std::invalid_argument("source IDs must fit uint16_t");
  }
  if (definition.subscriptions.size() > kMaxSubscribers) {
    throw std::invalid_argument("RouteTable supports at most 64 subscribers");
  }

  const std::size_t route_size = checked_table_size(limits.max_instrument_id,
                                                    kEventKindCount);
  const std::size_t sector_size = checked_table_size(limits.max_sector_id,
                                                     kEventKindCount);
  const std::size_t source_count = static_cast<std::size_t>(limits.max_source_id) + 1;
  const std::size_t source_words = (source_count + 63) / 64;
  const std::size_t subscriber_count = definition.subscriptions.size();
  if (subscriber_count != 0 &&
      source_words > std::numeric_limits<std::size_t>::max() / subscriber_count) {
    throw std::length_error("source ACL size overflows size_t");
  }

  std::vector<SubscriberMask> routes(route_size, 0);
  std::vector<SubscriberMask> sector_masks(sector_size, 0);
  std::vector<std::uint32_t> instrument_sectors(
      static_cast<std::size_t>(limits.max_instrument_id) + 1, kNoSector);
  std::vector<std::uint64_t> source_masks(subscriber_count * source_words, 0);
  std::array<SubscriberMask, kEventKindCount> all_market_masks{};

  for (const InstrumentSector& assignment : definition.instrument_sectors) {
    if (assignment.instrument_id > limits.max_instrument_id ||
        assignment.sector_id > limits.max_sector_id) {
      throw std::invalid_argument("instrument/sector assignment exceeds route limits");
    }
    instrument_sectors[assignment.instrument_id] = assignment.sector_id;
  }

  for (std::size_t subscriber = 0; subscriber < subscriber_count; ++subscriber) {
    const RouteSubscription& subscription = definition.subscriptions[subscriber];
    if ((subscription.event_mask & ~kAllEventKinds) != 0) {
      throw std::invalid_argument("subscription has an unknown event kind bit");
    }
    for (const std::uint32_t instrument : subscription.instruments) {
      if (instrument > limits.max_instrument_id) {
        throw std::invalid_argument("subscription instrument exceeds route limits");
      }
    }
    for (const std::uint32_t sector : subscription.sectors) {
      if (sector > limits.max_sector_id) {
        throw std::invalid_argument("subscription sector exceeds route limits");
      }
    }
    for (const std::uint16_t source : subscription.allowed_sources) {
      if (source > limits.max_source_id) {
        throw std::invalid_argument("subscription source exceeds route limits");
      }
    }

    const SubscriberMask bit = SubscriberMask{1} << subscriber;
    for (std::size_t kind = 0; kind < kEventKindCount; ++kind) {
      if ((subscription.event_mask & (std::uint32_t{1} << kind)) == 0) {
        continue;
      }
      if (subscription.all_market) {
        all_market_masks[kind] |= bit;
      } else {
        for (const std::uint32_t sector : subscription.sectors) {
          sector_masks[static_cast<std::size_t>(sector) * kEventKindCount + kind] |= bit;
        }
      }
    }

    std::uint64_t* acl = source_masks.data() + subscriber * source_words;
    if (subscription.all_sources) {
      for (std::size_t word = 0; word < source_words; ++word) {
        acl[word] = std::numeric_limits<std::uint64_t>::max();
      }
    } else {
      for (const std::uint16_t source : subscription.allowed_sources) {
        acl[source / 64] |= std::uint64_t{1} << (source % 64);
      }
    }
  }

  const std::size_t instrument_count =
      static_cast<std::size_t>(limits.max_instrument_id) + 1;
  for (std::size_t instrument = 0; instrument < instrument_count; ++instrument) {
    const std::uint32_t sector = instrument_sectors[instrument];
    for (std::size_t kind = 0; kind < kEventKindCount; ++kind) {
      SubscriberMask mask = all_market_masks[kind];
      if (sector != kNoSector) {
        mask |= sector_masks[static_cast<std::size_t>(sector) * kEventKindCount + kind];
      }
      routes[instrument * kEventKindCount + kind] = mask;
    }
  }

  for (std::size_t subscriber = 0; subscriber < subscriber_count; ++subscriber) {
    const RouteSubscription& subscription = definition.subscriptions[subscriber];
    if (subscription.all_market) {
      continue;
    }
    const SubscriberMask bit = SubscriberMask{1} << subscriber;
    for (const std::uint32_t instrument : subscription.instruments) {
      for (std::size_t kind = 0; kind < kEventKindCount; ++kind) {
        if ((subscription.event_mask & (std::uint32_t{1} << kind)) != 0) {
          routes[static_cast<std::size_t>(instrument) * kEventKindCount + kind] |= bit;
        }
      }
    }
  }

  limits_ = limits;
  subscriber_count_ = subscriber_count;
  source_words_ = source_words;
  routes_ = std::move(routes);
  source_masks_ = std::move(source_masks);
}

SubscriberMask RouteTable::route(std::uint32_t instrument_id,
                                 md::EventKind kind) const noexcept {
  const auto kind_index = static_cast<std::uint8_t>(kind);
  if (instrument_id > limits_.max_instrument_id || kind_index >= kEventKindCount ||
      routes_.empty()) {
    return 0;
  }
  return routes_[static_cast<std::size_t>(instrument_id) * kEventKindCount + kind_index];
}

SubscriberMask RouteTable::matches(std::uint32_t instrument_id, md::EventKind kind,
                                   std::uint16_t source_id) const noexcept {
  SubscriberMask mask = route(instrument_id, kind);
  if (source_id > limits_.max_source_id) {
    return 0;
  }
  const std::size_t source_word = source_id / 64;
  const std::uint64_t source_bit = std::uint64_t{1} << (source_id % 64);
  SubscriberMask allowed = 0;
  while (mask != 0) {
    const auto subscriber = static_cast<std::size_t>(std::countr_zero(mask));
    const SubscriberMask subscriber_bit = SubscriberMask{1} << subscriber;
    if ((source_masks_[subscriber * source_words_ + source_word] & source_bit) != 0) {
      allowed |= subscriber_bit;
    }
    mask &= ~subscriber_bit;
  }
  return allowed;
}

RouteReader::RouteReader(std::atomic<std::uint64_t>& slot_epoch,
                         const RouteTable& table) noexcept
    : slot_epoch_(&slot_epoch), table_(&table) {}

RouteReader::~RouteReader() { reset(); }

RouteReader::RouteReader(RouteReader&& other) noexcept
    : slot_epoch_(other.slot_epoch_), table_(other.table_) {
  other.slot_epoch_ = nullptr;
  other.table_ = nullptr;
}

RouteReader& RouteReader::operator=(RouteReader&& other) noexcept {
  if (this != &other) {
    reset();
    slot_epoch_ = other.slot_epoch_;
    table_ = other.table_;
    other.slot_epoch_ = nullptr;
    other.table_ = nullptr;
  }
  return *this;
}

SubscriberMask RouteReader::matches(std::uint32_t instrument_id, md::EventKind kind,
                                    std::uint16_t source_id) const noexcept {
  return table_ == nullptr ? 0 : table_->matches(instrument_id, kind, source_id);
}

void RouteReader::reset() noexcept {
  if (slot_epoch_ != nullptr) {
    slot_epoch_->store(0, std::memory_order_release);
    slot_epoch_ = nullptr;
    table_ = nullptr;
  }
}

HotRouteTable::HotRouteTable(const RouteDefinition& initial,
                             std::size_t max_hot_threads)
    : hot_slots_(max_hot_threads == 0 ? nullptr
                                     : std::make_unique<HotSlot[]>(max_hot_threads)),
      max_hot_threads_(max_hot_threads) {
  if (max_hot_threads == 0) {
    throw std::invalid_argument("HotRouteTable requires at least one hot thread slot");
  }
  tables_[0].configure(initial);
  tables_[1].configure(initial);
}

HotThreadToken HotRouteTable::register_hot_thread() {
  std::lock_guard<std::mutex> lock(update_mutex_);
  if (registered_hot_threads_ == max_hot_threads_) {
    throw std::length_error("hot thread slots exhausted");
  }
  return {registered_hot_threads_++};
}

RouteReader HotRouteTable::reader(const HotThreadToken& token) const noexcept {
  if (token.slot >= registered_hot_threads_) {
    return {};
  }
  HotSlot& slot = hot_slots_[token.slot];
  for (;;) {
    const std::uint64_t epoch = epoch_.load(std::memory_order_acquire);
    slot.epoch.store(epoch + 1, std::memory_order_release);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (epoch_.load(std::memory_order_acquire) == epoch) {
      return RouteReader(slot.epoch, tables_[epoch & 1U]);
    }
    slot.epoch.store(0, std::memory_order_release);
  }
}

void HotRouteTable::update(const RouteDefinition& definition) {
  std::lock_guard<std::mutex> lock(update_mutex_);
  const std::uint64_t epoch = epoch_.load(std::memory_order_relaxed);
  if (epoch != 0) {
    for (std::size_t index = 0; index < registered_hot_threads_; ++index) {
      while (hot_slots_[index].epoch.load(std::memory_order_acquire) == epoch) {
        std::this_thread::yield();
      }
    }
  }
  tables_[(epoch + 1) & 1U].configure(definition);
  epoch_.store(epoch + 1, std::memory_order_release);
}

}  // namespace md::distribution
