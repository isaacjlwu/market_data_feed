#pragma once

#include "market/distribution/message_store.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace md::distribution {

struct OverwriteResult {
  bool overwritten{false};
};

struct PopResult {
  bool available{false};
  MessageDescriptor descriptor{};
  std::uint64_t skipped{0};

  bool gap() const noexcept { return skipped != 0; }
};

struct OverwriteStats {
  std::uint64_t published{0};
  std::uint64_t popped{0};
  std::uint64_t overruns{0};
  std::uint64_t dropped{0};
  std::uint64_t gaps{0};
  std::uint64_t gap_dropped{0};
};

// One producer and one consumer. The producer always succeeds and overwrites the
// oldest unread descriptor when full; only this consumer's descriptors are lost.
class OverwriteSpsc {
 public:
  explicit OverwriteSpsc(std::size_t capacity);

  OverwriteSpsc(const OverwriteSpsc&) = delete;
  OverwriteSpsc& operator=(const OverwriteSpsc&) = delete;

  OverwriteResult push(const MessageDescriptor& descriptor) noexcept;
  PopResult pop() noexcept;

  std::size_t capacity() const noexcept { return capacity_; }
  std::size_t size() const noexcept;
  bool empty() const noexcept { return size() == 0; }
  OverwriteStats stats() const noexcept;

 private:
  struct Cell {
    std::atomic<std::uint64_t> ring_sequence{0};
    std::atomic<std::uint64_t> message_sequence{0};
    std::atomic<std::uint64_t> generation{0};
    std::atomic<std::uint32_t> slot_offset{0};
  };

  const std::size_t capacity_;
  const std::size_t mask_;
  std::unique_ptr<Cell[]> cells_;

  alignas(64) std::atomic<std::uint64_t> tail_{0};
  std::atomic<std::uint64_t> published_{0};
  std::atomic<std::uint64_t> overruns_{0};
  std::atomic<std::uint64_t> dropped_{0};

  alignas(64) std::atomic<std::uint64_t> head_{0};
  std::atomic<std::uint64_t> popped_{0};
  std::atomic<std::uint64_t> gaps_{0};
  std::atomic<std::uint64_t> gap_dropped_{0};
};

}  // namespace md::distribution
