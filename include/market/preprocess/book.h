#pragma once

#include "market/event.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace md::preprocess {

struct PriceLevel {
  std::int64_t price{0};
  std::int64_t quantity{0};
};

struct L2Book {
  std::uint32_t instrument_id{0};
  std::uint16_t source_id{0};
  std::uint8_t depth{0};
  std::size_t bid_depth{0};
  std::size_t ask_depth{0};
  std::size_t order_count{0};
  std::array<PriceLevel, kMaxDepth> bids{};
  std::array<PriceLevel, kMaxDepth> asks{};
  bool crossed{false};
  std::int64_t last_trade_price{0};
  std::int64_t last_trade_quantity{0};
  std::int64_t exchange_time_ns{kUnavailableSequence};
  std::int64_t source_sequence{kUnavailableSequence};
  std::uint64_t update_count{0};
};

struct BookConfig {
  std::size_t depth{5};
  std::size_t max_orders{256};
  std::size_t max_levels_per_side{256};
};

enum class BookError : std::uint8_t {
  None = 0,
  NonBookEvent = 1,
  CapacityExceeded = 2,
  InvalidOrder = 3,
  DuplicateOrder = 4,
  UnknownOrder = 5,
  InvalidSide = 6,
  InvalidAction = 7,
  InvalidPrice = 8,
  InvalidQuantity = 9,
  NumericOverflow = 10,
};

struct BookUpdate {
  BookError error{BookError::None};
  bool changed{false};
  std::uint32_t instrument_id{0};
  std::uint16_t source_id{0};
  explicit operator bool() const noexcept { return error == BookError::None; }
};

// Order quantities are resting quantities. Execute/Cancel subtract, Delete
// removes the full order, and Replace atomically moves it to a new reference.
// OrderBookDelta New/Change set an absolute price-level quantity; Delete with a
// zero quantity removes the level, otherwise it subtracts the given quantity.
class OrderBook {
 public:
  explicit OrderBook(BookConfig config = {});
  OrderBook(std::uint32_t instrument_id, std::uint16_t source_id, BookConfig config = {});

  BookUpdate apply(const MarketEvent& event) noexcept;
  void reset() noexcept;
  const L2Book& snapshot() const noexcept { return snapshot_; }
  bool active() const noexcept { return active_; }

 private:
  struct OrderEntry {
    bool occupied{false};
    std::uint64_t reference{0};
    Side side{Side::Unknown};
    std::int64_t price{0};
    std::int64_t quantity{0};
  };
  struct MutableLevel {
    std::int64_t price{0};
    std::int64_t quantity{0};
  };

  BookUpdate apply_order(const MarketEvent& event) noexcept;
  BookUpdate apply_delta(const MarketEvent& event) noexcept;
  BookUpdate apply_quote(const MarketEvent& event) noexcept;
  BookUpdate apply_trade(const MarketEvent& event) noexcept;
  OrderEntry* find_order(std::uint64_t reference) noexcept;
  const OrderEntry* find_order(std::uint64_t reference) const noexcept;
  OrderEntry* free_order() noexcept;
  MutableLevel* find_level(Side side, std::int64_t price) noexcept;
  const MutableLevel* find_level(Side side, std::int64_t price) const noexcept;
  MutableLevel* free_level(Side side) noexcept;
  bool can_add(Side side, std::int64_t price, std::int64_t quantity) const noexcept;
  void add_level(Side side, std::int64_t price, std::int64_t quantity) noexcept;
  bool reduce_level(Side side, std::int64_t price, std::int64_t quantity) noexcept;
  void set_level(Side side, std::int64_t price, std::int64_t quantity) noexcept;
  void rebuild() noexcept;
  void finish(const MarketEvent& event, BookUpdate& result) noexcept;
  void activate(std::uint32_t instrument_id, std::uint16_t source_id) noexcept;
  void deactivate() noexcept;

  BookConfig config_;
  bool active_{false};
  L2Book snapshot_{};
  std::vector<OrderEntry> orders_;
  std::vector<MutableLevel> bids_;
  std::vector<MutableLevel> asks_;

  friend class BookManager;
};

// Books are isolated by (instrument_id, source_id). Every book, order table and
// price-level table is allocated by the constructor; apply only activates a
// previously unused slot and never grows a container.
class BookManager {
 public:
  BookManager(std::size_t book_capacity, BookConfig config = {});
  BookUpdate apply(const MarketEvent& event) noexcept;
  const L2Book* find(std::uint32_t instrument_id, std::uint16_t source_id) const noexcept;
  OrderBook* find_book(std::uint32_t instrument_id, std::uint16_t source_id) noexcept;
  const OrderBook* find_book(std::uint32_t instrument_id,
                             std::uint16_t source_id) const noexcept;
  std::size_t size() const noexcept { return size_; }
  std::size_t capacity() const noexcept { return books_.size(); }

 private:
  std::size_t size_{0};
  std::vector<OrderBook> books_;
};

}  // namespace md::preprocess
