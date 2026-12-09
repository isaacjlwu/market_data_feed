#include "market/distribution/overwrite_spsc.h"

#include <stdexcept>

namespace md::distribution {

OverwriteSpsc::OverwriteSpsc(std::size_t capacity)
    : capacity_(capacity), mask_(capacity - 1) {
  if (capacity == 0 || (capacity & (capacity - 1)) != 0) {
    throw std::invalid_argument("OverwriteSpsc capacity must be a non-zero power of two");
  }
  cells_ = std::make_unique<Cell[]>(capacity_);
}

OverwriteResult OverwriteSpsc::push(const MessageDescriptor& descriptor) noexcept {
  const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
  const std::uint64_t head = head_.load(std::memory_order_acquire);
  const bool overwritten = tail - head >= capacity_;
  if (overwritten) {
    overruns_.fetch_add(1, std::memory_order_relaxed);
    dropped_.fetch_add(1, std::memory_order_relaxed);
  }

  Cell& cell = cells_[tail & mask_];
  // Invalidate the old ticket before touching payload fields. A reader that
  // raced an overwrite must fail its second ticket check.
  cell.ring_sequence.store(0, std::memory_order_release);
  cell.slot_offset.store(descriptor.slot_offset, std::memory_order_relaxed);
  cell.generation.store(descriptor.generation, std::memory_order_relaxed);
  cell.message_sequence.store(descriptor.sequence, std::memory_order_relaxed);
  cell.ring_sequence.store(tail + 1, std::memory_order_release);
  tail_.store(tail + 1, std::memory_order_release);
  published_.fetch_add(1, std::memory_order_relaxed);
  return {overwritten};
}

PopResult OverwriteSpsc::pop() noexcept {
  std::uint64_t total_skipped = 0;
  for (;;) {
    const std::uint64_t tail = tail_.load(std::memory_order_acquire);
    std::uint64_t head = head_.load(std::memory_order_relaxed);
    if (head == tail) {
      return {};
    }

    const std::uint64_t oldest = tail > capacity_ ? tail - capacity_ : 0;
    if (head < oldest) {
      const std::uint64_t skipped = oldest - head;
      total_skipped += skipped;
      gap_dropped_.fetch_add(skipped, std::memory_order_relaxed);
      gaps_.fetch_add(1, std::memory_order_relaxed);
      head = oldest;
      head_.store(head, std::memory_order_release);
    }

    const std::uint64_t expected = head + 1;
    Cell& cell = cells_[head & mask_];
    if (cell.ring_sequence.load(std::memory_order_acquire) != expected) {
      continue;
    }
    MessageDescriptor descriptor;
    descriptor.slot_offset = cell.slot_offset.load(std::memory_order_relaxed);
    descriptor.generation = cell.generation.load(std::memory_order_relaxed);
    descriptor.sequence = cell.message_sequence.load(std::memory_order_relaxed);
    descriptor.reserved = 0;
    if (cell.ring_sequence.load(std::memory_order_acquire) != expected) {
      continue;
    }

    head_.store(head + 1, std::memory_order_release);
    popped_.fetch_add(1, std::memory_order_relaxed);
    return {true, descriptor, total_skipped};
  }
}

std::size_t OverwriteSpsc::size() const noexcept {
  const std::uint64_t head = head_.load(std::memory_order_acquire);
  const std::uint64_t tail = tail_.load(std::memory_order_acquire);
  const std::uint64_t pending = tail - head;
  return static_cast<std::size_t>(pending > capacity_ ? capacity_ : pending);
}

OverwriteStats OverwriteSpsc::stats() const noexcept {
  return {published_.load(std::memory_order_relaxed),
          popped_.load(std::memory_order_relaxed),
          overruns_.load(std::memory_order_relaxed),
          dropped_.load(std::memory_order_relaxed),
          gaps_.load(std::memory_order_relaxed),
          gap_dropped_.load(std::memory_order_relaxed)};
}

}  // namespace md::distribution
