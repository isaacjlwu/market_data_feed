#include "market/distribution/shm_channel.h"

#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <system_error>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#if (defined(__x86_64__) || defined(__i386__)) && (defined(__GNUC__) || defined(__clang__))
#include <immintrin.h>
#define MD_SHM_X86_CRC 1
#else
#define MD_SHM_X86_CRC 0
#endif

namespace md::distribution {
namespace {

constexpr std::uint64_t kMagic = 0x4D4453484D563131ULL;  // "MDSHMV11"
constexpr std::uint32_t kVersion = 1;

struct SharedHeader {
  alignas(64) std::atomic<std::uint64_t> published{0};
  std::uint64_t magic{kMagic};
  std::uint32_t version{kVersion};
  std::uint32_t header_size{sizeof(SharedHeader)};
  std::uint64_t capacity{0};
  std::uint64_t mapping_bytes{0};
  std::uint32_t event_size{sizeof(MarketEvent)};
  std::uint32_t slot_size{0};
};

struct SharedSlot {
  alignas(64) std::atomic<std::uint64_t> sequence{0};
  std::atomic<std::uint32_t> crc{0};
  MarketEvent event{};
};

static_assert(std::is_trivially_copyable_v<MarketEvent>);

constexpr std::array<std::uint32_t, 256> make_crc_table() {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < table.size(); ++i) {
    std::uint32_t value = i;
    for (int bit = 0; bit < 8; ++bit) {
      value = (value & 1U) != 0U ? (value >> 1U) ^ 0xEDB88320U : value >> 1U;
    }
    table[i] = value;
  }
  return table;
}

constexpr auto kCrcTable = make_crc_table();

std::uint32_t event_crc_portable(const MarketEvent& event) noexcept {
  const auto* bytes = reinterpret_cast<const std::uint8_t*>(&event);
  std::uint32_t crc = 0xFFFFFFFFU;
  for (std::size_t i = 0; i < sizeof(event); ++i) {
    crc = kCrcTable[(crc ^ bytes[i]) & 0xFFU] ^ (crc >> 8U);
  }
  return crc ^ 0xFFFFFFFFU;
}

#if MD_SHM_X86_CRC
__attribute__((target("sse4.2"))) std::uint32_t event_crc_hardware(
    const MarketEvent& event) noexcept {
  const auto* bytes = reinterpret_cast<const std::uint8_t*>(&event);
  std::uint64_t crc = 0xFFFFFFFFU;
  std::size_t offset = 0;
  for (; offset + sizeof(std::uint64_t) <= sizeof(event); offset += sizeof(std::uint64_t)) {
    std::uint64_t word = 0;
    std::memcpy(&word, bytes + offset, sizeof(word));
    crc = _mm_crc32_u64(crc, word);
  }
  std::uint32_t tail = static_cast<std::uint32_t>(crc);
  for (; offset < sizeof(event); ++offset) {
    tail = _mm_crc32_u8(tail, bytes[offset]);
  }
  return tail ^ 0xFFFFFFFFU;
}
#endif

std::uint32_t event_crc(const MarketEvent& event) noexcept {
#if MD_SHM_X86_CRC
  if (__builtin_cpu_supports("sse4.2")) {
    return event_crc_hardware(event);
  }
#endif
  return event_crc_portable(event);
}

std::string normalize_name(std::string_view name) {
  if (name.empty()) {
    throw std::invalid_argument("SHM channel name is empty");
  }
  std::string normalized = name.front() == '/' ? std::string(name) : "/" + std::string(name);
  if (normalized.size() == 1 || normalized.find('/', 1) != std::string::npos ||
      normalized.find('\0', 1) != std::string::npos) {
    throw std::invalid_argument("SHM channel name must contain one slash-prefixed component");
  }
  return normalized;
}

[[noreturn]] void throw_errno(const std::string& operation, int error_number) {
  throw std::system_error(error_number, std::generic_category(), operation);
}

std::size_t checked_mapping_size(std::size_t capacity) {
  if (capacity == 0) {
    throw std::invalid_argument("SHM channel capacity must be positive");
  }
  constexpr auto kMax = std::numeric_limits<std::size_t>::max();
  if (capacity > (kMax - sizeof(SharedHeader)) / sizeof(SharedSlot) ||
      sizeof(SharedHeader) + capacity * sizeof(SharedSlot) >
          static_cast<std::size_t>(std::numeric_limits<off_t>::max())) {
    throw std::invalid_argument("SHM channel mapping size overflows off_t");
  }
  return sizeof(SharedHeader) + capacity * sizeof(SharedSlot);
}

SharedSlot* slots_for(SharedHeader* header) noexcept {
  return reinterpret_cast<SharedSlot*>(reinterpret_cast<std::uint8_t*>(header) +
                                      sizeof(SharedHeader));
}

const SharedSlot* slots_for(const SharedHeader* header) noexcept {
  return reinterpret_cast<const SharedSlot*>(reinterpret_cast<const std::uint8_t*>(header) +
                                            sizeof(SharedHeader));
}

void validate_header(const SharedHeader& header, std::size_t file_size) {
  const bool valid = header.magic == kMagic && header.version == kVersion &&
                     header.header_size == sizeof(SharedHeader) && header.capacity != 0 &&
                     header.event_size == sizeof(MarketEvent) &&
                     header.slot_size == sizeof(SharedSlot) &&
                     header.mapping_bytes == file_size &&
                     checked_mapping_size(static_cast<std::size_t>(header.capacity)) == file_size;
  if (!valid) {
    throw std::runtime_error("SHM channel layout is incompatible or corrupt");
  }
}

bool copy_if_complete(const SharedSlot& slot, std::uint64_t expected,
                      MarketEvent& output) noexcept {
  const std::uint64_t before = slot.sequence.load(std::memory_order_acquire);
  if (before != expected) {
    return false;
  }
  const std::uint32_t crc_before = slot.crc.load(std::memory_order_relaxed);
  std::memcpy(&output, &slot.event, sizeof(output));
  std::atomic_thread_fence(std::memory_order_acquire);
  const std::uint32_t crc_after = slot.crc.load(std::memory_order_relaxed);
  const std::uint64_t after = slot.sequence.load(std::memory_order_acquire);
  return before == after && crc_before == crc_after && crc_after == event_crc(output);
}

}  // namespace

struct ShmChannelWriter::Impl {
  explicit Impl(ShmChannelConfig input) : config(std::move(input)) {
    config.name = normalize_name(config.name);
    mapping_bytes = checked_mapping_size(config.capacity);
    header_size = sizeof(SharedHeader);
    slot_size = sizeof(SharedSlot);

    int descriptor = ::shm_open(config.name.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC,
                                S_IRUSR | S_IWUSR);
    if (descriptor < 0) {
      throw_errno("shm_open(create " + config.name + ")", errno);
    }

    void* mapped = MAP_FAILED;
    try {
      if (::ftruncate(descriptor, static_cast<off_t>(mapping_bytes)) != 0) {
        throw_errno("ftruncate(" + config.name + ")", errno);
      }
      mapped = ::mmap(nullptr, mapping_bytes, PROT_READ | PROT_WRITE, MAP_SHARED, descriptor, 0);
      if (mapped == MAP_FAILED) {
        throw_errno("mmap(" + config.name + ")", errno);
      }
      const int close_result = ::close(descriptor);
      descriptor = -1;
      if (close_result != 0) {
        throw_errno("close(" + config.name + ")", errno);
      }

      header = new (mapped) SharedHeader{};
      header->capacity = config.capacity;
      header->mapping_bytes = mapping_bytes;
      header->slot_size = sizeof(SharedSlot);
      slots = slots_for(header);
      for (std::size_t i = 0; i < config.capacity; ++i) {
        new (slots + i) SharedSlot{};
      }
    } catch (...) {
      const int saved_errno = errno;
      if (mapped != MAP_FAILED) {
        ::munmap(mapped, mapping_bytes);
      }
      if (descriptor >= 0) {
        ::close(descriptor);
      }
      ::shm_unlink(config.name.c_str());
      errno = saved_errno;
      throw;
    }
  }

  ~Impl() {
    if (header != nullptr) {
      ::munmap(header, mapping_bytes);
    }
    if (config.unlink_on_destroy) {
      ::shm_unlink(config.name.c_str());
    }
  }

  ShmChannelConfig config;
  SharedHeader* header{nullptr};
  SharedSlot* slots{nullptr};
  std::size_t mapping_bytes{0};
  std::size_t header_size{0};
  std::size_t slot_size{0};
  std::uint64_t next_sequence{1};
};

ShmChannelWriter::ShmChannelWriter(ShmChannelConfig config) : impl_(new Impl(std::move(config))) {}
ShmChannelWriter::ShmChannelWriter(std::string_view name, std::size_t capacity)
    : ShmChannelWriter(ShmChannelConfig{std::string(name), capacity, true}) {}
ShmChannelWriter::~ShmChannelWriter() = default;

bool ShmChannelWriter::publish(const MarketEvent& event) noexcept {
  const std::uint64_t sequence = impl_->next_sequence;
  if (sequence == 0 || sequence == std::numeric_limits<std::uint64_t>::max()) {
    return false;
  }

  SharedSlot& slot = impl_->slots[(sequence - 1U) % impl_->config.capacity];
  // Seq_cst prevents subsequent event stores from moving ahead of invalidation.
  slot.sequence.store(0, std::memory_order_seq_cst);
  std::memcpy(&slot.event, &event, sizeof(event));
  slot.crc.store(event_crc(event), std::memory_order_relaxed);
  slot.sequence.store(sequence, std::memory_order_release);
  impl_->header->published.store(sequence, std::memory_order_release);
  ++impl_->next_sequence;
  return true;
}

std::string_view ShmChannelWriter::name() const noexcept { return impl_->config.name; }
std::size_t ShmChannelWriter::capacity() const noexcept { return impl_->config.capacity; }
std::size_t ShmChannelWriter::mapping_size() const noexcept { return impl_->mapping_bytes; }
std::uint64_t ShmChannelWriter::published() const noexcept {
  return impl_->header->published.load(std::memory_order_acquire);
}
std::uint64_t ShmChannelWriter::overwritten() const noexcept {
  const std::uint64_t count = published();
  return count > capacity() ? count - capacity() : 0;
}

bool ShmChannelWriter::unlink(std::string_view name) {
  const std::string normalized = normalize_name(name);
  return ::shm_unlink(normalized.c_str()) == 0;
}

struct ShmChannelReader::Impl {
  explicit Impl(std::string_view input_name) : name(normalize_name(input_name)) {
    int descriptor = ::shm_open(name.c_str(), O_RDONLY | O_CLOEXEC, 0);
    if (descriptor < 0) {
      throw_errno("shm_open(attach " + name + ")", errno);
    }

    void* mapped = MAP_FAILED;
    try {
      struct stat status {};
      if (::fstat(descriptor, &status) != 0 || status.st_size < 0) {
        throw_errno("fstat(" + name + ")", errno);
      }
      mapping_bytes = static_cast<std::size_t>(status.st_size);
      if (mapping_bytes < sizeof(SharedHeader)) {
        throw std::runtime_error("SHM channel is smaller than its fixed header");
      }
      mapped = ::mmap(nullptr, mapping_bytes, PROT_READ, MAP_SHARED, descriptor, 0);
      if (mapped == MAP_FAILED) {
        throw_errno("mmap(" + name + ")", errno);
      }
      const int close_result = ::close(descriptor);
      descriptor = -1;
      if (close_result != 0) {
        throw_errno("close(" + name + ")", errno);
      }

      header = static_cast<const SharedHeader*>(mapped);
      validate_header(*header, mapping_bytes);
      channel_capacity = static_cast<std::size_t>(header->capacity);
      slots = slots_for(header);
    } catch (...) {
      if (mapped != MAP_FAILED) {
        ::munmap(mapped, mapping_bytes);
      }
      if (descriptor >= 0) {
        ::close(descriptor);
      }
      throw;
    }
  }

  ~Impl() {
    if (header != nullptr) {
      ::munmap(const_cast<SharedHeader*>(header), mapping_bytes);
    }
  }

  std::string name;
  const SharedHeader* header{nullptr};
  const SharedSlot* slots{nullptr};
  std::size_t mapping_bytes{0};
  std::size_t channel_capacity{0};
  std::uint64_t next{1};
  std::uint64_t overrun_count{0};
  std::uint64_t missed{0};
  std::uint64_t corruption_count{0};
};

ShmChannelReader::ShmChannelReader(std::string_view name) : impl_(new Impl(name)) {}
ShmChannelReader::~ShmChannelReader() = default;

ShmReadResult ShmChannelReader::read(MarketEvent& event) noexcept {
  ShmReadResult result;
  std::uint64_t published = impl_->header->published.load(std::memory_order_acquire);
  if (published == 0 || impl_->next > published) {
    return result;
  }

  const std::uint64_t oldest = published > impl_->channel_capacity
                                   ? published - impl_->channel_capacity + 1U
                                   : 1U;
  bool recover = impl_->next < oldest;
  std::uint64_t target = recover ? published : impl_->next;

  for (int attempt = 0; attempt < 3; ++attempt) {
    const SharedSlot& slot = impl_->slots[(target - 1U) % impl_->channel_capacity];
    if (copy_if_complete(slot, target, event)) {
      result.sequence = target;
      if (recover) {
        result.missed_events = target - impl_->next;
        impl_->missed += result.missed_events;
        ++impl_->overrun_count;
        result.status = ShmReadStatus::Overrun;
      } else {
        result.status = ShmReadStatus::Ok;
      }
      impl_->next = target + 1U;
      return result;
    }

    const std::uint64_t latest = impl_->header->published.load(std::memory_order_acquire);
    if (latest == published && target == latest) {
      break;
    }
    published = latest;
    target = latest;
    recover = true;
  }

  // Reject the torn/corrupt newest event and recover to the newest position.
  result.status = ShmReadStatus::Corrupt;
  result.sequence = published;
  if (published > impl_->next) {
    result.missed_events = published - impl_->next;
    impl_->missed += result.missed_events;
  }
  impl_->next = published + 1U;
  ++impl_->corruption_count;
  return result;
}

std::string_view ShmChannelReader::name() const noexcept { return impl_->name; }
std::size_t ShmChannelReader::capacity() const noexcept { return impl_->channel_capacity; }
std::size_t ShmChannelReader::mapping_size() const noexcept { return impl_->mapping_bytes; }
std::uint64_t ShmChannelReader::next_sequence() const noexcept { return impl_->next; }
std::uint64_t ShmChannelReader::overruns() const noexcept { return impl_->overrun_count; }
std::uint64_t ShmChannelReader::missed_events() const noexcept { return impl_->missed; }
std::uint64_t ShmChannelReader::corruptions() const noexcept { return impl_->corruption_count; }

}  // namespace md::distribution
