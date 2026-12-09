#include "market/distribution/runtime_tuning.h"

#include <cerrno>
#include <cstring>
#include <sched.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>

namespace md::distribution {
namespace {

TuningResult failure(const char* operation) {
  return {false, std::string(operation) + ": " + std::strerror(errno)};
}

}  // namespace

TuningResult pin_current_thread(unsigned int cpu) noexcept {
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  if (::sched_setaffinity(0, sizeof(set), &set) != 0) return failure("sched_setaffinity");
  return {true, {}};
}

TuningResult set_current_thread_fifo(int priority) noexcept {
  if (priority < 1 || priority > 99) return {false, "FIFO priority must be in [1, 99]"};
  sched_param parameter{};
  parameter.sched_priority = priority;
  if (::sched_setscheduler(0, SCHED_FIFO, &parameter) != 0) return failure("sched_setscheduler");
  return {true, {}};
}

TuningResult lock_current_process_memory() noexcept {
  if (::mlockall(MCL_CURRENT | MCL_FUTURE) != 0) return failure("mlockall");
  return {true, {}};
}

HugePageMapping::~HugePageMapping() { destroy(); }

TuningResult HugePageMapping::create(std::size_t bytes) noexcept {
  destroy();
  if (bytes == 0) return {false, "mapping size must be positive"};
  const long page_size = ::sysconf(_SC_PAGESIZE);
  if (page_size <= 0) return failure("sysconf");
  size_ = ((bytes + static_cast<std::size_t>(page_size) - 1) / static_cast<std::size_t>(page_size)) *
          static_cast<std::size_t>(page_size);
#ifdef MAP_HUGETLB
  data_ = ::mmap(nullptr, size_, PROT_READ | PROT_WRITE,
                 MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB, -1, 0);
  if (data_ != MAP_FAILED) {
    huge_pages_ = true;
    return {true, {}};
  }
  const std::string hugepage_error = std::strerror(errno);
#else
  const std::string hugepage_error = "MAP_HUGETLB is unavailable";
#endif
  data_ = ::mmap(nullptr, size_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (data_ == MAP_FAILED) {
    data_ = nullptr;
    return failure("mmap");
  }
  huge_pages_ = false;
  return {false, "huge pages unavailable: " + hugepage_error + "; ordinary mapping used"};
}

void HugePageMapping::destroy() noexcept {
  if (data_ != nullptr) ::munmap(data_, size_);
  data_ = nullptr;
  size_ = 0;
  huge_pages_ = false;
}

void* HugePageMapping::data() noexcept { return data_; }
std::size_t HugePageMapping::size() const noexcept { return size_; }
bool HugePageMapping::huge_pages() const noexcept { return huge_pages_; }

}  // namespace md::distribution
