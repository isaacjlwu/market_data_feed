#pragma once

#include <atomic>
#include <cstddef>
#include <memory>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace md {

template <typename T>
class SpscQueue {
 public:
  explicit SpscQueue(std::size_t capacity)
      : capacity_(capacity), mask_(capacity - 1), slots_(capacity == 0 ? nullptr : new Slot[capacity]) {
    if (capacity == 0 || (capacity & (capacity - 1)) != 0) {
      throw std::invalid_argument("SPSC capacity must be a non-zero power of two");
    }
  }

  ~SpscQueue() {
    const std::size_t head = head_.load(std::memory_order_relaxed);
    const std::size_t tail = tail_.load(std::memory_order_relaxed);
    for (std::size_t index = head; index != tail; ++index) {
      ptr(index)->~T();
    }
  }

  SpscQueue(const SpscQueue&) = delete;
  SpscQueue& operator=(const SpscQueue&) = delete;

  bool try_push(const T& value) { return emplace(value); }
  bool try_push(T&& value) { return emplace(std::move(value)); }

  template <typename... Args>
  bool emplace(Args&&... args) {
    const std::size_t tail = tail_.load(std::memory_order_relaxed);
    const std::size_t head = head_.load(std::memory_order_acquire);
    if (tail - head == capacity_) {
      return false;
    }
    ::new (static_cast<void*>(slots_[tail & mask_].storage)) T(std::forward<Args>(args)...);
    const std::size_t pending = tail + 1 - head;
    auto high = high_watermark_.load(std::memory_order_relaxed);
    while (pending > high && !high_watermark_.compare_exchange_weak(
                                high, pending, std::memory_order_relaxed)) {}
    tail_.store(tail + 1, std::memory_order_release);
    return true;
  }

  bool try_pop(T& value) {
    const std::size_t head = head_.load(std::memory_order_relaxed);
    const std::size_t tail = tail_.load(std::memory_order_acquire);
    if (head == tail) {
      return false;
    }
    T* item = ptr(head);
    value = std::move(*item);
    item->~T();
    head_.store(head + 1, std::memory_order_release);
    return true;
  }

  std::size_t capacity() const noexcept { return capacity_; }
  std::size_t high_watermark() const noexcept {
    return high_watermark_.load(std::memory_order_acquire);
  }
  bool empty() const noexcept {
    return head_.load(std::memory_order_acquire) == tail_.load(std::memory_order_acquire);
  }
  std::size_t size() const noexcept {
    const std::size_t head = head_.load(std::memory_order_acquire);
    const std::size_t tail = tail_.load(std::memory_order_acquire);
    return tail - head;
  }

 private:
  struct Slot {
    alignas(T) std::byte storage[sizeof(T)];
  };

  T* ptr(std::size_t index) noexcept {
    return std::launder(reinterpret_cast<T*>(slots_[index & mask_].storage));
  }

  std::size_t capacity_;
  std::size_t mask_;
  std::unique_ptr<Slot[]> slots_;

  alignas(64) std::atomic<std::size_t> head_{0};
  alignas(64) std::atomic<std::size_t> tail_{0};
  alignas(64) std::atomic<std::size_t> high_watermark_{0};
};

}  // namespace md
