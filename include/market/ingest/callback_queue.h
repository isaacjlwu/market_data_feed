#pragma once

#include "market/event.h"
#include "market/spsc_queue.h"

#include <cstddef>
#include <cstdint>

namespace md::ingest {

class CallbackQueue {
 public:
  explicit CallbackQueue(std::size_t capacity) : queue_(capacity) {}

  bool try_submit(const MarketEvent& event) noexcept {
    if (queue_.try_push(event)) {
      return true;
    }
    ++dropped_;
    return false;
  }

  bool try_consume(MarketEvent& event) noexcept { return queue_.try_pop(event); }
  std::uint64_t dropped() const noexcept { return dropped_; }
  std::size_t size() const noexcept { return queue_.size(); }

 private:
  SpscQueue<MarketEvent> queue_;
  std::uint64_t dropped_{0};
};

}  // namespace md::ingest
