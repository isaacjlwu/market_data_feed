#pragma once

#include <cstddef>
#include <string>

namespace md::distribution {

struct TuningResult {
  bool applied{false};
  std::string error;
};

TuningResult pin_current_thread(unsigned int cpu) noexcept;
TuningResult set_current_thread_fifo(int priority) noexcept;
TuningResult lock_current_process_memory() noexcept;

class HugePageMapping {
 public:
  HugePageMapping() = default;
  ~HugePageMapping();
  HugePageMapping(const HugePageMapping&) = delete;
  HugePageMapping& operator=(const HugePageMapping&) = delete;

  TuningResult create(std::size_t bytes) noexcept;
  void destroy() noexcept;
  void* data() noexcept;
  std::size_t size() const noexcept;
  bool huge_pages() const noexcept;

 private:
  void* data_{nullptr};
  std::size_t size_{0};
  bool huge_pages_{false};
};

}  // namespace md::distribution
