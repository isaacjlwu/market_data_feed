#include "market/distribution/message_store.h"

#include <cstring>
#include <limits>
#include <stdexcept>

namespace md::distribution {

MessageStore::MessageStore(std::size_t capacity) : capacity_(capacity) {
  if (capacity == 0 ||
      capacity > static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max())) {
    throw std::invalid_argument("MessageStore capacity must be in [1, UINT32_MAX]");
  }
  if (capacity > std::numeric_limits<std::size_t>::max() / kPayloadWords) {
    throw std::length_error("MessageStore payload size overflows size_t");
  }
  slots_ = std::make_unique<Slot[]>(capacity_);
  payloads_ = std::make_unique<std::atomic<std::uint64_t>[]>(capacity_ * kPayloadWords);
}

// 设计取舍：
// - 仅支持单生产者：next_sequence_ 用普通变量即可，写侧也无需比较版本；
//   version 的奇数/偶数只用于标记"正在写/已写完"。
// - 正文用 atomic<uint64_t> 字数组而非普通 char 缓冲区：读者可能在写者覆盖
//   同一槽位时拷数据，普通字节的并发读写属于 UB。逐字 relaxed 写入保证拷
//   贝成本低；最后以 release 写入偶数 version 发布整条消息，读者再用
//   seqlock 的双重检查拒绝撕裂数据。
// - 环形复用会覆盖最旧槽位（最新数据优先），旧 descriptor 由 read() 中的
//   generation/sequence 检查拒绝。
MessageDescriptor MessageStore::publish(const MarketEvent& event) noexcept {
  const std::uint64_t sequence = ++next_sequence_;
  const auto slot_offset =
      static_cast<std::uint32_t>((sequence - 1) % capacity_);
  Slot& slot = slots_[slot_offset];
  const std::uint64_t old_version = slot.version.load(std::memory_order_relaxed);
  const std::uint64_t writing_version = old_version + 1;
  const std::uint64_t published_version = old_version + 2;
  slot.version.store(writing_version, std::memory_order_relaxed);

  const auto* source = reinterpret_cast<const std::byte*>(&event);
  std::atomic<std::uint64_t>* destination =
      payloads_.get() + static_cast<std::size_t>(slot_offset) * kPayloadWords;
  for (std::size_t word_index = 0; word_index < kPayloadWords; ++word_index) {
    std::uint64_t word = 0;
    const std::size_t byte_offset = word_index * sizeof(std::uint64_t);
    const std::size_t remaining = sizeof(MarketEvent) - byte_offset;
    const std::size_t bytes = remaining < sizeof(std::uint64_t)
                                  ? remaining
                                  : sizeof(std::uint64_t);
    std::memcpy(&word, source + byte_offset, bytes);
    destination[word_index].store(word, std::memory_order_relaxed);
  }
  slot.sequence.store(sequence, std::memory_order_relaxed);
  slot.version.store(published_version, std::memory_order_release);
  return {sequence, published_version / 2, slot_offset, 0};
}

bool MessageStore::validate(const MessageDescriptor& descriptor) const noexcept {
  if (descriptor.slot_offset >= capacity_ || descriptor.sequence == 0 ||
      descriptor.generation == 0) {
    return false;
  }
  const Slot& slot = slots_[descriptor.slot_offset];
  const std::uint64_t version = slot.version.load(std::memory_order_acquire);
  return (version & 1U) == 0 && version / 2 == descriptor.generation &&
         slot.sequence.load(std::memory_order_relaxed) == descriptor.sequence;
}

bool MessageStore::read(const MessageDescriptor& descriptor,
                        MarketEvent& event) const noexcept {
  if (descriptor.slot_offset >= capacity_ || descriptor.sequence == 0 ||
      descriptor.generation == 0) {
    return false;
  }

  const Slot& slot = slots_[descriptor.slot_offset];
  const std::uint64_t before = slot.version.load(std::memory_order_acquire);
  if ((before & 1U) != 0 || before / 2 != descriptor.generation ||
      slot.sequence.load(std::memory_order_relaxed) != descriptor.sequence) {
    return false;
  }

  MarketEvent candidate{};
  auto* destination = reinterpret_cast<std::byte*>(&candidate);
  const std::atomic<std::uint64_t>* source =
      payloads_.get() + static_cast<std::size_t>(descriptor.slot_offset) * kPayloadWords;
  for (std::size_t word_index = 0; word_index < kPayloadWords; ++word_index) {
    const std::uint64_t word = source[word_index].load(std::memory_order_relaxed);
    const std::size_t byte_offset = word_index * sizeof(std::uint64_t);
    const std::size_t remaining = sizeof(MarketEvent) - byte_offset;
    const std::size_t bytes = remaining < sizeof(std::uint64_t)
                                  ? remaining
                                  : sizeof(std::uint64_t);
    std::memcpy(destination + byte_offset, &word, bytes);
  }
  // 作用：acquire fence 阻止上面的 payload load 被重排到下面的 version 复检
  // 之后，保证"第二次读到同一个 version"确实意味着拷贝期间没有发生过覆盖。
  // 第二次 version load 用 acquire 与写者的 release store 配对，确保看到它
  // 发布的 payload。
  std::atomic_thread_fence(std::memory_order_acquire);
  const std::uint64_t after = slot.version.load(std::memory_order_acquire);
  if (before != after || (after & 1U) != 0 ||
      slot.sequence.load(std::memory_order_relaxed) != descriptor.sequence) {
    return false;
  }
  event = candidate;
  return true;
}

}  // namespace md::distribution
