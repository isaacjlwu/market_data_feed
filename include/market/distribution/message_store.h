#pragma once

#include "market/event.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>

namespace md::distribution {

struct MessageDescriptor {
  std::uint64_t sequence{0};
  std::uint64_t generation{0};
  std::uint32_t slot_offset{0};
  std::uint32_t reserved{0};
};

static_assert(std::is_standard_layout_v<MessageDescriptor>);
static_assert(std::is_trivially_copyable_v<MessageDescriptor>);

// A single producer publishes into preallocated slots. Any number of readers may
// validate and copy a descriptor; generation/version checks reject stale or
// concurrently overwritten messages.
class MessageStore {
 public:
  explicit MessageStore(std::size_t capacity);

  MessageStore(const MessageStore&) = delete;
  MessageStore& operator=(const MessageStore&) = delete;

  MessageDescriptor publish(const MarketEvent& event) noexcept;
  bool validate(const MessageDescriptor& descriptor) const noexcept;
  bool read(const MessageDescriptor& descriptor, MarketEvent& event) const noexcept;

  std::size_t capacity() const noexcept { return capacity_; }
  std::uint64_t published() const noexcept { return next_sequence_; }

 private:
  struct alignas(64) Slot {
    std::atomic<std::uint64_t> version{0};
    std::atomic<std::uint64_t> sequence{0};
  };

  // 按64位对齐
  static constexpr std::size_t kPayloadWords =
      (sizeof(MarketEvent) + sizeof(std::uint64_t) - 1) / sizeof(std::uint64_t);

  std::size_t capacity_;
  std::unique_ptr<Slot[]> slots_;
  std::unique_ptr<std::atomic<std::uint64_t>[]> payloads_;
  std::uint64_t next_sequence_{0};
};

}  // namespace md::distribution
