#pragma once

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <new>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <thread>
#include <type_traits>
#include <unistd.h>

namespace live {
namespace shm_detail {

struct alignas(64) Header {
  char magic[8]{};
  std::uint32_t version{0};
  std::uint32_t header_bytes{0};
  std::uint64_t mapping_bytes{0};
  std::uint64_t record_bytes{0};
  std::uint64_t capacity{0};
  std::uint32_t ready{0};
  std::uint32_t reserved{0};
  std::uint8_t padding[24]{};
  alignas(64) std::atomic<std::uint64_t> head{0};
  alignas(64) std::atomic<std::uint64_t> tail{0};
};

static_assert(sizeof(Header) == 256);

inline bool power_of_two(std::size_t value) {
  return value != 0 && (value & (value - 1)) == 0;
}

inline std::runtime_error error(const std::string& operation, const std::string& name) {
  return std::runtime_error(operation + " " + name + ": " + std::strerror(errno));
}

inline void spin_wait() noexcept {
  // Skylake 起 PAUSE 约 140 周期，64 次在 2.8 GHz 下约 3.2 μs，
  // 会直接叠加到 SHM 交接延迟上；缩到 8 次约 0.4 μs，代价是空转更频繁。
  constexpr int kPauseCount = 8;
  for (int i = 0; i < kPauseCount; ++i) {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
  }
}

template <typename T>
struct Slot {
  alignas(64) T value;
};

template <typename T>
class Mapping {
 public:
  Mapping() = default;
  ~Mapping() {
    if (base_ != nullptr) ::munmap(base_, bytes_);
    if (fd_ >= 0) ::close(fd_);
  }
  Mapping(const Mapping&) = delete;
  Mapping& operator=(const Mapping&) = delete;

 protected:
  void map(int fd, std::size_t bytes, bool writable) {
    fd_ = fd;
    bytes_ = bytes;
    void* result = ::mmap(nullptr, bytes, PROT_READ | (writable ? PROT_WRITE : 0), MAP_SHARED, fd, 0);
    if (result == MAP_FAILED) throw error("mmap", name_);
    base_ = static_cast<std::uint8_t*>(result);
  }

  Header* header() { return reinterpret_cast<Header*>(base_); }
  const Header* header() const { return reinterpret_cast<const Header*>(base_); }
  Slot<T>* slots() { return reinterpret_cast<Slot<T>*>(base_ + sizeof(Header)); }

  std::string name_;
  int fd_{-1};
  std::uint8_t* base_{nullptr};
  std::size_t bytes_{0};
};

}  // namespace shm_detail

template <typename T>
class ShmWriter final : private shm_detail::Mapping<T> {
  static_assert(std::is_trivially_copyable_v<T>);
  using Base = shm_detail::Mapping<T>;
  using Header = shm_detail::Header;
  using Slot = shm_detail::Slot<T>;

 public:
  ShmWriter(std::string name, std::size_t capacity) {
    this->name_ = std::move(name);
    if (!shm_detail::power_of_two(capacity)) throw std::invalid_argument("SHM capacity must be a power of two");
    const std::size_t bytes = sizeof(Header) + capacity * sizeof(Slot);
    const int fd = ::shm_open(this->name_.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0) throw shm_detail::error("shm_open(create)", this->name_);
    bool created = false;
    try {
      if (::ftruncate(fd, static_cast<off_t>(bytes)) != 0) throw shm_detail::error("ftruncate", this->name_);
      this->map(fd, bytes, true);
      auto* header = new (this->base_) Header{};
      std::memcpy(header->magic, "QLJRN001", 8);
      header->version = 1;
      header->header_bytes = sizeof(Header);
      header->mapping_bytes = bytes;
      header->record_bytes = sizeof(T);
      header->capacity = capacity;
      std::atomic_ref<std::uint32_t>(header->ready).store(1, std::memory_order_release);
      created = true;
    } catch (...) {
      if (this->base_ != nullptr) ::munmap(this->base_, this->bytes_);
      ::close(fd);
      this->base_ = nullptr;
      this->fd_ = -1;
      if (!created) ::shm_unlink(this->name_.c_str());
      throw;
    }
  }

  bool try_push(const T& value) noexcept {
    auto* header = this->header();
    const std::uint64_t head = header->head.load(std::memory_order_relaxed);
    const std::uint64_t tail = header->tail.load(std::memory_order_acquire);
    if (head - tail >= header->capacity) return false;
    this->slots()[head & (header->capacity - 1)].value = value;
    header->head.store(head + 1, std::memory_order_release);
    return true;
  }

  // Fault in every page of the mapping up front. A fresh tmpfs mapping is
  // populated lazily, so without this the first pass over the ring absorbs one
  // minor fault per page, which shows up as a long tail on push latency.
  void warm() noexcept {
    std::size_t page = static_cast<std::size_t>(::sysconf(_SC_PAGESIZE));
    if (page == 0) page = 4096;
    volatile std::uint8_t* p = reinterpret_cast<volatile std::uint8_t*>(this->base_);
    const std::size_t bytes = this->bytes_;
    for (std::size_t offset = 0; offset < bytes; offset += page) p[offset] = p[offset];
  }

  void push(const T& value) {
    while (!try_push(value)) std::this_thread::yield();
  }

  static void unlink(const std::string& name) { ::shm_unlink(name.c_str()); }
};

template <typename T>
class ShmReader final : private shm_detail::Mapping<T> {
  static_assert(std::is_trivially_copyable_v<T>);
  using Base = shm_detail::Mapping<T>;
  using Header = shm_detail::Header;
  using Slot = shm_detail::Slot<T>;

 public:
  explicit ShmReader(std::string name) {
    this->name_ = std::move(name);
    const int fd = ::shm_open(this->name_.c_str(), O_RDWR | O_CLOEXEC, 0);
    if (fd < 0) throw shm_detail::error("shm_open(read)", this->name_);
    struct stat status {};
    if (::fstat(fd, &status) != 0 || status.st_size < static_cast<off_t>(sizeof(Header))) {
      const int saved = errno;
      ::close(fd);
      errno = saved == 0 ? EINVAL : saved;
      throw shm_detail::error("fstat", this->name_);
    }
    this->map(fd, static_cast<std::size_t>(status.st_size), true);
    const auto* header = this->header();
    if (std::memcmp(header->magic, "QLJRN001", 8) != 0 || header->version != 1 ||
        header->header_bytes != sizeof(Header) || header->mapping_bytes != this->bytes_ ||
        header->record_bytes != sizeof(T) || !shm_detail::power_of_two(header->capacity) ||
        std::atomic_ref<const std::uint32_t>(header->ready).load(std::memory_order_acquire) != 1) {
      throw std::runtime_error("invalid or incompatible SHM journal: " + this->name_);
    }
  }

  bool try_pop(T& value) noexcept {
    const auto* header = this->header();
    const std::uint64_t tail = header->tail.load(std::memory_order_relaxed);
    const std::uint64_t head = header->head.load(std::memory_order_acquire);
    if (tail == head) return false;
    value = this->slots()[tail & (header->capacity - 1)].value;
    auto* mutable_header = const_cast<Header*>(header);
    mutable_header->tail.store(tail + 1, std::memory_order_release);
    return true;
  }

  void spin_wait() noexcept { shm_detail::spin_wait(); }
};

}  // namespace live
