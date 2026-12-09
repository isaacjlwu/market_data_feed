#include "market/preprocess/book.h"

#include <algorithm>
#include <limits>
#include <stdexcept>

namespace md::preprocess {
namespace {

bool valid_side(Side side) {
  return side == Side::Buy || side == Side::Sell;
}

void insert_top(std::array<PriceLevel, kMaxDepth>& output, std::size_t& count,
                std::size_t depth, PriceLevel level, bool bid) noexcept {
  if (level.quantity <= 0) {
    return;
  }
  std::size_t position = 0;
  while (position < count) {
    const bool already_better = bid ? output[position].price >= level.price
                                    : output[position].price <= level.price;
    if (!already_better) {
      break;
    }
    ++position;
  }
  if (position >= depth) {
    return;
  }
  if (count < depth) {
    ++count;
  }
  for (std::size_t i = count - 1; i > position; --i) {
    output[i] = output[i - 1];
  }
  output[position] = level;
}

}  // namespace

OrderBook::OrderBook(BookConfig config)
    : config_(config), orders_(config.max_orders), bids_(config.max_levels_per_side),
      asks_(config.max_levels_per_side) {
  if (config.depth == 0 || config.depth > kMaxDepth || config.max_orders == 0 ||
      config.max_levels_per_side == 0) {
    throw std::invalid_argument("invalid order book configuration");
  }
  snapshot_.depth = static_cast<std::uint8_t>(config.depth);
}

OrderBook::OrderBook(std::uint32_t instrument_id, std::uint16_t source_id, BookConfig config)
    : OrderBook(config) {
  activate(instrument_id, source_id);
}

void OrderBook::activate(std::uint32_t instrument_id, std::uint16_t source_id) noexcept {
  active_ = true;
  reset();
  snapshot_.instrument_id = instrument_id;
  snapshot_.source_id = source_id;
}

void OrderBook::deactivate() noexcept {
  reset();
  active_ = false;
  snapshot_.instrument_id = 0;
  snapshot_.source_id = 0;
}

void OrderBook::reset() noexcept {
  const auto instrument_id = snapshot_.instrument_id;
  const auto source_id = snapshot_.source_id;
  snapshot_ = L2Book{};
  snapshot_.instrument_id = instrument_id;
  snapshot_.source_id = source_id;
  snapshot_.depth = static_cast<std::uint8_t>(config_.depth);
  std::fill(orders_.begin(), orders_.end(), OrderEntry{});
  std::fill(bids_.begin(), bids_.end(), MutableLevel{});
  std::fill(asks_.begin(), asks_.end(), MutableLevel{});
}

BookUpdate OrderBook::apply(const MarketEvent& event) noexcept {
  BookUpdate result;
  result.instrument_id = event.instrument_id;
  result.source_id = event.source_id;
  if (!active_ || event.instrument_id != snapshot_.instrument_id ||
      event.source_id != snapshot_.source_id) {
    result.error = BookError::InvalidOrder;
    return result;
  }

  switch (event.kind) {
    case EventKind::Order:
      result = apply_order(event);
      break;
    case EventKind::OrderBookDelta:
      result = apply_delta(event);
      break;
    case EventKind::Quote:
      result = apply_quote(event);
      break;
    case EventKind::Trade:
      result = apply_trade(event);
      break;
    default:
      result.error = BookError::NonBookEvent;
      return result;
  }
  if (result.error == BookError::None) {
    finish(event, result);
  }
  return result;
}

BookUpdate OrderBook::apply_order(const MarketEvent& event) noexcept {
  BookUpdate result;
  result.instrument_id = event.instrument_id;
  result.source_id = event.source_id;

  if (event.order_action == OrderAction::Add) {
    if (event.order_reference == 0 || event.order_price <= 0) {
      result.error = BookError::InvalidOrder;
      return result;
    }
    if (event.order_quantity <= 0) {
      result.error = BookError::InvalidQuantity;
      return result;
    }
    if (!valid_side(event.side)) {
      result.error = BookError::InvalidSide;
      return result;
    }
    if (find_order(event.order_reference) != nullptr) {
      result.error = BookError::DuplicateOrder;
      return result;
    }
    auto* order = free_order();
    if (order == nullptr) {
      result.error = BookError::CapacityExceeded;
      return result;
    }
    if (!can_add(event.side, event.order_price, event.order_quantity)) {
      result.error = find_level(event.side, event.order_price) == nullptr &&
                             free_level(event.side) == nullptr
                         ? BookError::CapacityExceeded
                         : BookError::NumericOverflow;
      return result;
    }
    add_level(event.side, event.order_price, event.order_quantity);
    order->occupied = true;
    order->reference = event.order_reference;
    order->side = event.side;
    order->price = event.order_price;
    order->quantity = event.order_quantity;
    result.changed = true;
    return result;
  }

  if (event.order_action == OrderAction::Execute ||
      event.order_action == OrderAction::Cancel) {
    if (event.order_reference == 0) {
      result.error = BookError::InvalidOrder;
      return result;
    }
    if (event.order_quantity <= 0) {
      result.error = BookError::InvalidQuantity;
      return result;
    }
    auto* order = find_order(event.order_reference);
    if (order == nullptr) {
      result.error = BookError::UnknownOrder;
      return result;
    }
    if (event.order_quantity > order->quantity) {
      result.error = BookError::InvalidQuantity;
      return result;
    }
    if (!reduce_level(order->side, order->price, event.order_quantity)) {
      result.error = BookError::InvalidOrder;
      return result;
    }
    order->quantity -= event.order_quantity;
    if (order->quantity == 0) {
      *order = OrderEntry{};
    }
    result.changed = true;
    return result;
  }

  if (event.order_action == OrderAction::Delete) {
    if (event.order_reference == 0) {
      result.error = BookError::InvalidOrder;
      return result;
    }
    auto* order = find_order(event.order_reference);
    if (order == nullptr) {
      result.error = BookError::UnknownOrder;
      return result;
    }
    if (!reduce_level(order->side, order->price, order->quantity)) {
      result.error = BookError::InvalidOrder;
      return result;
    }
    *order = OrderEntry{};
    result.changed = true;
    return result;
  }

  if (event.order_action == OrderAction::Replace) {
    if (event.order_reference == 0 || event.new_order_reference == 0 ||
        event.order_reference == event.new_order_reference) {
      result.error = BookError::InvalidOrder;
      return result;
    }
    if (event.order_price <= 0) {
      result.error = BookError::InvalidPrice;
      return result;
    }
    if (event.order_quantity <= 0) {
      result.error = BookError::InvalidQuantity;
      return result;
    }
    auto* order = find_order(event.order_reference);
    if (order == nullptr) {
      result.error = BookError::UnknownOrder;
      return result;
    }
    if (find_order(event.new_order_reference) != nullptr) {
      result.error = BookError::DuplicateOrder;
      return result;
    }
    const auto side = event.side == Side::Unknown ? order->side : event.side;
    if (!valid_side(side)) {
      result.error = BookError::InvalidSide;
      return result;
    }
    const auto* old_level = find_level(order->side, order->price);
    if (old_level == nullptr || old_level->quantity < order->quantity) {
      result.error = BookError::InvalidOrder;
      return result;
    }
    const bool same_level = side == order->side && event.order_price == order->price;
    if (same_level) {
      const auto remaining = old_level->quantity - order->quantity;
      if (event.order_quantity > std::numeric_limits<std::int64_t>::max() - remaining) {
        result.error = BookError::NumericOverflow;
        return result;
      }
    } else if (!can_add(side, event.order_price, event.order_quantity)) {
      result.error = find_level(side, event.order_price) == nullptr && free_level(side) == nullptr
                         ? BookError::CapacityExceeded
                         : BookError::NumericOverflow;
      return result;
    }

    reduce_level(order->side, order->price, order->quantity);
    add_level(side, event.order_price, event.order_quantity);
    order->reference = event.new_order_reference;
    order->side = side;
    order->price = event.order_price;
    order->quantity = event.order_quantity;
    result.changed = true;
    return result;
  }

  result.error = BookError::InvalidAction;
  return result;
}

BookUpdate OrderBook::apply_delta(const MarketEvent& event) noexcept {
  BookUpdate result;
  result.instrument_id = event.instrument_id;
  result.source_id = event.source_id;
  if (!valid_side(event.side)) {
    result.error = BookError::InvalidSide;
    return result;
  }
  if (event.order_price <= 0) {
    result.error = BookError::InvalidPrice;
    return result;
  }
  if (event.order_quantity < 0) {
    result.error = BookError::InvalidQuantity;
    return result;
  }

  auto* level = find_level(event.side, event.order_price);
  if (event.update_action == UpdateAction::Delete) {
    if (level == nullptr) {
      return result;
    }
    const auto quantity = event.order_quantity == 0 ? level->quantity : event.order_quantity;
    if (quantity > level->quantity) {
      result.error = BookError::InvalidQuantity;
      return result;
    }
    reduce_level(event.side, event.order_price, quantity);
    result.changed = true;
    return result;
  }
  if (event.update_action != UpdateAction::New &&
      event.update_action != UpdateAction::Change) {
    result.error = BookError::InvalidAction;
    return result;
  }
  if (event.order_quantity > 0 && level == nullptr && free_level(event.side) == nullptr) {
    auto& levels = event.side == Side::Buy ? bids_ : asks_;
    auto* worst = &levels.front();
    for (auto& candidate : levels) {
      const bool worse = event.side == Side::Buy ? candidate.price < worst->price
                                                 : candidate.price > worst->price;
      if (worse) {
        worst = &candidate;
      }
    }
    const bool better = event.side == Side::Buy ? event.order_price > worst->price
                                                : event.order_price < worst->price;
    if (!better) {
      result.error = BookError::CapacityExceeded;
      return result;
    }
    *worst = MutableLevel{};
  }
  const auto previous = level == nullptr ? 0 : level->quantity;
  set_level(event.side, event.order_price, event.order_quantity);
  result.changed = previous != event.order_quantity;
  return result;
}

// A Quote event carries a complete top-N snapshot. Replace the level tables
// and drop the order-level index because a snapshot has no order references.
BookUpdate OrderBook::apply_quote(const MarketEvent& event) noexcept {
  BookUpdate result;
  result.instrument_id = event.instrument_id;
  result.source_id = event.source_id;
  if (event.depth > kMaxDepth) {
    result.error = BookError::InvalidQuantity;
    return result;
  }

  for (auto& order : orders_) order = OrderEntry{};
  for (auto& level : bids_) level = MutableLevel{};
  for (auto& level : asks_) level = MutableLevel{};

  const std::size_t depth = std::min<std::size_t>(event.depth, kMaxDepth);
  for (std::size_t index = 0; index < depth; ++index) {
    const auto bid_price = event.bid_prices[index];
    const auto bid_quantity = event.bid_quantities[index];
    if (bid_quantity < 0 || (bid_quantity > 0 && bid_price <= 0)) {
      result.error = BookError::InvalidQuantity;
      return result;
    }
    if (bid_quantity > 0 && !can_add(Side::Buy, bid_price, bid_quantity)) {
      result.error = BookError::CapacityExceeded;
      return result;
    }
    if (bid_quantity > 0) add_level(Side::Buy, bid_price, bid_quantity);

    const auto ask_price = event.ask_prices[index];
    const auto ask_quantity = event.ask_quantities[index];
    if (ask_quantity < 0 || (ask_quantity > 0 && ask_price <= 0)) {
      result.error = BookError::InvalidQuantity;
      return result;
    }
    if (ask_quantity > 0 && !can_add(Side::Sell, ask_price, ask_quantity)) {
      result.error = BookError::CapacityExceeded;
      return result;
    }
    if (ask_quantity > 0) add_level(Side::Sell, ask_price, ask_quantity);
  }
  result.changed = true;
  return result;
}

BookUpdate OrderBook::apply_trade(const MarketEvent& event) noexcept {
  BookUpdate result;
  result.instrument_id = event.instrument_id;
  result.source_id = event.source_id;
  if (event.order_action == OrderAction::Cancel) {
    result.error = BookError::InvalidAction;
    return result;
  }
  if (event.trade_price <= 0) {
    result.error = BookError::InvalidPrice;
    return result;
  }
  if (event.trade_quantity <= 0) {
    result.error = BookError::InvalidQuantity;
    return result;
  }
  if (event.bid_order_reference != 0 && event.bid_order_reference == event.ask_order_reference) {
    result.error = BookError::InvalidOrder;
    return result;
  }

  auto* bid = event.bid_order_reference == 0 ? nullptr : find_order(event.bid_order_reference);
  auto* ask = event.ask_order_reference == 0 ? nullptr : find_order(event.ask_order_reference);
  if ((event.bid_order_reference != 0 && bid == nullptr) ||
      (event.ask_order_reference != 0 && ask == nullptr)) {
    result.error = BookError::UnknownOrder;
    return result;
  }
  if ((bid != nullptr && event.trade_quantity > bid->quantity) ||
      (ask != nullptr && event.trade_quantity > ask->quantity)) {
    result.error = BookError::InvalidQuantity;
    return result;
  }
  if (bid != nullptr) {
    const auto* level = find_level(bid->side, bid->price);
    if (level == nullptr || level->quantity < event.trade_quantity) {
      result.error = BookError::InvalidOrder;
      return result;
    }
  }
  if (ask != nullptr) {
    const auto* level = find_level(ask->side, ask->price);
    if (level == nullptr || level->quantity < event.trade_quantity) {
      result.error = BookError::InvalidOrder;
      return result;
    }
  }

  if (bid != nullptr) {
    reduce_level(bid->side, bid->price, event.trade_quantity);
    bid->quantity -= event.trade_quantity;
    if (bid->quantity == 0) {
      *bid = OrderEntry{};
    }
  }
  if (ask != nullptr) {
    reduce_level(ask->side, ask->price, event.trade_quantity);
    ask->quantity -= event.trade_quantity;
    if (ask->quantity == 0) {
      *ask = OrderEntry{};
    }
  }
  snapshot_.last_trade_price = event.trade_price;
  snapshot_.last_trade_quantity = event.trade_quantity;
  result.changed = true;
  return result;
}

OrderBook::OrderEntry* OrderBook::find_order(std::uint64_t reference) noexcept {
  for (auto& order : orders_) {
    if (order.occupied && order.reference == reference) {
      return &order;
    }
  }
  return nullptr;
}

const OrderBook::OrderEntry* OrderBook::find_order(std::uint64_t reference) const noexcept {
  for (const auto& order : orders_) {
    if (order.occupied && order.reference == reference) {
      return &order;
    }
  }
  return nullptr;
}

OrderBook::OrderEntry* OrderBook::free_order() noexcept {
  for (auto& order : orders_) {
    if (!order.occupied) {
      return &order;
    }
  }
  return nullptr;
}

OrderBook::MutableLevel* OrderBook::find_level(Side side, std::int64_t price) noexcept {
  auto& levels = side == Side::Buy ? bids_ : asks_;
  for (auto& level : levels) {
    if (level.quantity > 0 && level.price == price) {
      return &level;
    }
  }
  return nullptr;
}

const OrderBook::MutableLevel* OrderBook::find_level(Side side,
                                                     std::int64_t price) const noexcept {
  const auto& levels = side == Side::Buy ? bids_ : asks_;
  for (const auto& level : levels) {
    if (level.quantity > 0 && level.price == price) {
      return &level;
    }
  }
  return nullptr;
}

OrderBook::MutableLevel* OrderBook::free_level(Side side) noexcept {
  auto& levels = side == Side::Buy ? bids_ : asks_;
  for (auto& level : levels) {
    if (level.quantity == 0) {
      return &level;
    }
  }
  return nullptr;
}

bool OrderBook::can_add(Side side, std::int64_t price, std::int64_t quantity) const noexcept {
  if (quantity < 0) {
    return false;
  }
  const auto& levels = side == Side::Buy ? bids_ : asks_;
  bool has_free = false;
  for (const auto& level : levels) {
    if (level.quantity > 0 && level.price == price) {
      return quantity <= std::numeric_limits<std::int64_t>::max() - level.quantity;
    }
    has_free = has_free || level.quantity == 0;
  }
  return has_free;
}

void OrderBook::add_level(Side side, std::int64_t price, std::int64_t quantity) noexcept {
  auto* level = find_level(side, price);
  if (level == nullptr) {
    level = free_level(side);
    level->price = price;
  }
  level->quantity += quantity;
}

bool OrderBook::reduce_level(Side side, std::int64_t price,
                             std::int64_t quantity) noexcept {
  auto* level = find_level(side, price);
  if (level == nullptr || quantity < 0 || quantity > level->quantity) {
    return false;
  }
  level->quantity -= quantity;
  if (level->quantity == 0) {
    level->price = 0;
  }
  return true;
}

void OrderBook::set_level(Side side, std::int64_t price, std::int64_t quantity) noexcept {
  auto* level = find_level(side, price);
  if (quantity == 0) {
    if (level != nullptr) {
      *level = MutableLevel{};
    }
    return;
  }
  if (level == nullptr) {
    level = free_level(side);
    level->price = price;
  }
  level->quantity = quantity;
}

void OrderBook::rebuild() noexcept {
  snapshot_.bids.fill(PriceLevel{});
  snapshot_.asks.fill(PriceLevel{});
  snapshot_.bid_depth = 0;
  snapshot_.ask_depth = 0;
  snapshot_.order_count = 0;
  for (const auto& order : orders_) {
    if (order.occupied) {
      ++snapshot_.order_count;
    }
  }
  for (const auto& level : bids_) {
    insert_top(snapshot_.bids, snapshot_.bid_depth, config_.depth,
               {level.price, level.quantity}, true);
  }
  for (const auto& level : asks_) {
    insert_top(snapshot_.asks, snapshot_.ask_depth, config_.depth,
               {level.price, level.quantity}, false);
  }
  snapshot_.crossed = snapshot_.bid_depth > 0 && snapshot_.ask_depth > 0 &&
                      snapshot_.bids[0].price >= snapshot_.asks[0].price;
}

void OrderBook::finish(const MarketEvent& event, BookUpdate& result) noexcept {
  rebuild();
  snapshot_.exchange_time_ns = event.exchange_time_ns;
  snapshot_.source_sequence = event.source_sequence;
  ++snapshot_.update_count;
  result.instrument_id = snapshot_.instrument_id;
  result.source_id = snapshot_.source_id;
}

BookManager::BookManager(std::size_t book_capacity, BookConfig config) {
  if (book_capacity == 0) {
    throw std::invalid_argument("book capacity must be positive");
  }
  books_.reserve(book_capacity);
  for (std::size_t i = 0; i < book_capacity; ++i) {
    books_.emplace_back(config);
  }
}

BookUpdate BookManager::apply(const MarketEvent& event) noexcept {
  auto* book = find_book(event.instrument_id, event.source_id);
  bool activated = false;
  if (book == nullptr) {
    for (auto& candidate : books_) {
      if (!candidate.active()) {
        book = &candidate;
        break;
      }
    }
    if (book == nullptr) {
      BookUpdate result;
      result.error = BookError::CapacityExceeded;
      result.instrument_id = event.instrument_id;
      result.source_id = event.source_id;
      return result;
    }
    book->activate(event.instrument_id, event.source_id);
    activated = true;
  }
  auto result = book->apply(event);
  if (activated) {
    if (result.error == BookError::None) {
      ++size_;
    } else {
      book->deactivate();
    }
  }
  return result;
}

OrderBook* BookManager::find_book(std::uint32_t instrument_id,
                                  std::uint16_t source_id) noexcept {
  for (auto& book : books_) {
    if (book.active() && book.snapshot().instrument_id == instrument_id &&
        book.snapshot().source_id == source_id) {
      return &book;
    }
  }
  return nullptr;
}

const OrderBook* BookManager::find_book(std::uint32_t instrument_id,
                                        std::uint16_t source_id) const noexcept {
  for (const auto& book : books_) {
    if (book.active() && book.snapshot().instrument_id == instrument_id &&
        book.snapshot().source_id == source_id) {
      return &book;
    }
  }
  return nullptr;
}

const L2Book* BookManager::find(std::uint32_t instrument_id,
                                std::uint16_t source_id) const noexcept {
  const auto* book = find_book(instrument_id, source_id);
  return book == nullptr ? nullptr : &book->snapshot();
}

}  // namespace md::preprocess
