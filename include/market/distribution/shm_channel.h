#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace md::distribution {

struct ShmChannelConfig {
  std::string name;
  std::size_t capacity{1024};
  bool unlink_on_destroy{true};
};

enum class ShmReadStatus : std::uint8_t {
  Ok = 0,
  Empty = 1,
  // The reader skipped stale slots and returns the newest complete event.
  Overrun = 2,
  // A torn or corrupt newest slot was rejected; the next read starts after it.
  Corrupt = 3,
};

struct ShmReadResult {
  ShmReadStatus status{ShmReadStatus::Empty};
  std::uint64_t sequence{0};
  std::uint64_t missed_events{0};
};

class ShmChannelWriter {
 public:
  explicit ShmChannelWriter(ShmChannelConfig config);
  ShmChannelWriter(std::string_view name, std::size_t capacity);
  ~ShmChannelWriter();

  ShmChannelWriter(const ShmChannelWriter&) = delete;
  ShmChannelWriter& operator=(const ShmChannelWriter&) = delete;

  // No allocation, locking, or system calls occur after construction.
  bool publish(const MarketEvent& event) noexcept;

  std::string_view name() const noexcept;
  std::size_t capacity() const noexcept;
  std::size_t mapping_size() const noexcept;
  std::uint64_t published() const noexcept;
  std::uint64_t overwritten() const noexcept;

  static bool unlink(std::string_view name);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

class ShmChannelReader {
 public:
  explicit ShmChannelReader(std::string_view name);
  ~ShmChannelReader();

  ShmChannelReader(const ShmChannelReader&) = delete;
  ShmChannelReader& operator=(const ShmChannelReader&) = delete;

  // On Overrun, event contains the newest valid slot and missed_events counts
  // all older slots skipped by this read. Empty leaves event unchanged.
  ShmReadResult read(MarketEvent& event) noexcept;

  std::string_view name() const noexcept;
  std::size_t capacity() const noexcept;
  std::size_t mapping_size() const noexcept;
  std::uint64_t next_sequence() const noexcept;
  std::uint64_t overruns() const noexcept;
  std::uint64_t missed_events() const noexcept;
  std::uint64_t corruptions() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md::distribution
