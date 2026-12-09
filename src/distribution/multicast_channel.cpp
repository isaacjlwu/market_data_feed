#include "market/distribution/multicast_channel.h"

#include <algorithm>
#include <array>
#include <arpa/inet.h>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <ctime>
#include <limits>
#include <netinet/in.h>
#include <stdexcept>
#include <system_error>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>
#include <utility>

#if defined(__linux__)
// 兼容不暴露该常量的 libc 头文件；Linux 上 SCM_TIMESTAMPNS == SO_TIMESTAMPNS。
#ifndef SCM_TIMESTAMPNS
#define SCM_TIMESTAMPNS SO_TIMESTAMPNS
#endif
#endif

namespace md::distribution {
namespace {

constexpr std::uint32_t kMagic = 0x4D444D43U;  // "MDMC"
constexpr std::uint16_t kVersion = 1;
constexpr std::size_t kCrcOffset = 36;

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

std::uint32_t crc_update(std::uint32_t crc, const std::uint8_t* data, std::size_t size) noexcept {
  for (std::size_t i = 0; i < size; ++i) {
    crc = kCrcTable[(crc ^ data[i]) & 0xFFU] ^ (crc >> 8U);
  }
  return crc;
}

std::uint32_t packet_crc(const std::uint8_t* datagram) noexcept {
  std::uint32_t crc = crc_update(0xFFFFFFFFU, datagram, kCrcOffset);
  crc = crc_update(crc, datagram + kMulticastHeaderSize, sizeof(MarketEvent));
  return crc ^ 0xFFFFFFFFU;
}

void put_u16(std::uint8_t* output, std::size_t offset, std::uint16_t value) noexcept {
  output[offset] = static_cast<std::uint8_t>(value >> 8U);
  output[offset + 1] = static_cast<std::uint8_t>(value);
}

void put_u32(std::uint8_t* output, std::size_t offset, std::uint32_t value) noexcept {
  for (std::size_t i = 0; i < 4; ++i) {
    output[offset + i] = static_cast<std::uint8_t>(value >> (24U - 8U * i));
  }
}

void put_u64(std::uint8_t* output, std::size_t offset, std::uint64_t value) noexcept {
  for (std::size_t i = 0; i < 8; ++i) {
    output[offset + i] = static_cast<std::uint8_t>(value >> (56U - 8U * i));
  }
}

std::uint16_t get_u16(const std::uint8_t* input, std::size_t offset) noexcept {
  return static_cast<std::uint16_t>((static_cast<std::uint16_t>(input[offset]) << 8U) |
                                    static_cast<std::uint16_t>(input[offset + 1]));
}

std::uint32_t get_u32(const std::uint8_t* input, std::size_t offset) noexcept {
  std::uint32_t value = 0;
  for (std::size_t i = 0; i < 4; ++i) {
    value = (value << 8U) | input[offset + i];
  }
  return value;
}

std::uint64_t get_u64(const std::uint8_t* input, std::size_t offset) noexcept {
  std::uint64_t value = 0;
  for (std::size_t i = 0; i < 8; ++i) {
    value = (value << 8U) | input[offset + i];
  }
  return value;
}

bool decode_datagram(const std::uint8_t* datagram, std::size_t size,
                     SequencedEvent& output) noexcept {
  if (datagram == nullptr || size != kMulticastDatagramSize ||
      get_u32(datagram, 0) != kMagic || get_u16(datagram, 4) != kVersion ||
      get_u16(datagram, 6) != kMulticastHeaderSize || get_u32(datagram, 20) != 0 ||
      get_u64(datagram, 24) == 0 || get_u32(datagram, 32) != sizeof(MarketEvent) ||
      get_u32(datagram, kCrcOffset) != packet_crc(datagram)) {
    return false;
  }
  output.epoch = get_u64(datagram, 8);
  output.stream_id = get_u32(datagram, 16);
  output.sequence = get_u64(datagram, 24);
  std::memcpy(&output.event, datagram + kMulticastHeaderSize, sizeof(MarketEvent));
  return true;
}

// 从 recvmsg 的控制消息里取内核软件收包时间；没有时返回 0。
std::int64_t kernel_receive_time_ns(msghdr& message) noexcept {
  std::int64_t stamp_ns = 0;
#if defined(__linux__)
  for (cmsghdr* header = CMSG_FIRSTHDR(&message); header != nullptr;
       header = CMSG_NXTHDR(&message, header)) {
    if (header->cmsg_level == SOL_SOCKET && header->cmsg_type == SCM_TIMESTAMPNS &&
        header->cmsg_len >= CMSG_LEN(sizeof(timespec))) {
      timespec stamp{};
      std::memcpy(&stamp, CMSG_DATA(header), sizeof(stamp));
      stamp_ns = static_cast<std::int64_t>(stamp.tv_sec) * 1000000000LL +
                 static_cast<std::int64_t>(stamp.tv_nsec);
    }
  }
#endif
  return stamp_ns;
}

in_addr parse_address(const std::string& text, const char* description) {
  in_addr address{};
  const int result = ::inet_pton(AF_INET, text.c_str(), &address);
  if (result == 1) {
    return address;
  }
  if (result < 0) {
    throw std::system_error(errno, std::generic_category(), description);
  }
  throw std::invalid_argument(std::string(description) + ": invalid IPv4 address: " + text);
}

in_addr multicast_group(const std::string& text) {
  const in_addr group = parse_address(text, "multicast group");
  if (IN_MULTICAST(ntohl(group.s_addr)) == 0) {
    throw std::invalid_argument("multicast group is not in 224.0.0.0/4: " + text);
  }
  return group;
}

[[noreturn]] void throw_socket(const char* operation) {
  const int error_number = errno;
  throw std::system_error(error_number, std::generic_category(), operation);
}

struct SocketError {
  const char* operation{nullptr};
  int number{0};

  void clear() noexcept {
    operation = nullptr;
    number = 0;
  }
  void set(const char* current_operation, int error_number = 0) noexcept {
    operation = current_operation;
    number = error_number;
  }
  std::string message() const {
    if (operation == nullptr) {
      return {};
    }
    if (number == 0) {
      return operation;
    }
    return std::string(operation) + ": " +
           std::error_code(number, std::generic_category()).message();
  }
};

}  // namespace

std::size_t encode_multicast_datagram(std::uint64_t epoch, std::uint32_t stream_id,
                                      std::uint64_t sequence, const MarketEvent& event,
                                      std::uint8_t* output, std::size_t capacity) noexcept {
  if (output == nullptr || capacity < kMulticastDatagramSize || sequence == 0) {
    return 0;
  }
  put_u32(output, 0, kMagic);
  put_u16(output, 4, kVersion);
  put_u16(output, 6, static_cast<std::uint16_t>(kMulticastHeaderSize));
  put_u64(output, 8, epoch);
  put_u32(output, 16, stream_id);
  put_u32(output, 20, 0);
  put_u64(output, 24, sequence);
  put_u32(output, 32, static_cast<std::uint32_t>(sizeof(MarketEvent)));
  put_u32(output, kCrcOffset, 0);
  std::memcpy(output + kMulticastHeaderSize, &event, sizeof(event));
  put_u32(output, kCrcOffset, packet_crc(output));
  return kMulticastDatagramSize;
}

std::vector<std::uint8_t> make_multicast_datagram(std::uint64_t epoch, std::uint32_t stream_id,
                                                  std::uint64_t sequence,
                                                  const MarketEvent& event) {
  std::vector<std::uint8_t> datagram(kMulticastDatagramSize);
  if (encode_multicast_datagram(epoch, stream_id, sequence, event, datagram.data(),
                                datagram.size()) == 0) {
    throw std::invalid_argument("multicast sequence must be positive");
  }
  return datagram;
}

struct MulticastReorderWindow::Impl {
  struct Slot {
    bool occupied{false};
    SequencedEvent packet{};
  };

  explicit Impl(MulticastReorderConfig input)
      : config(input),
        current_epoch(input.epoch),
        next(input.first_sequence),
        highest(input.first_sequence - 1U),
        slots(input.window_size) {
    if (config.window_size == 0) {
      throw std::invalid_argument("multicast reorder window must be positive");
    }
    if (config.first_sequence == 0) {
      throw std::invalid_argument("multicast first sequence must be positive");
    }
  }

  bool occupied(std::uint64_t sequence) const noexcept {
    const Slot& slot = slots[sequence % slots.size()];
    return slot.occupied && slot.packet.sequence == sequence;
  }

  MulticastReorderConfig config;
  std::uint64_t current_epoch{0};
  std::uint64_t next;
  std::uint64_t highest{0};
  std::vector<Slot> slots;
  MulticastStats stats{};
};

MulticastReorderWindow::MulticastReorderWindow(MulticastReorderConfig config)
    : impl_(new Impl(config)) {}
MulticastReorderWindow::~MulticastReorderWindow() = default;

MulticastAcceptResult MulticastReorderWindow::accept(
    const std::uint8_t* datagram, std::size_t size, std::vector<SequencedEvent>& delivered,
    std::int64_t receive_time_ns) {
  SequencedEvent packet;
  MulticastAcceptResult result;
  if (!decode_datagram(datagram, size, packet)) {
    ++impl_->stats.invalid_datagrams;
    result.status = MulticastAcceptStatus::Invalid;
    return result;
  }
  if (receive_time_ns > 0) {
    packet.event.receive_time_ns = receive_time_ns;
  }
  if (packet.stream_id != impl_->config.stream_id) {
    ++impl_->stats.ignored_datagrams;
    result.status = MulticastAcceptStatus::Ignored;
    return result;
  }
  if (impl_->current_epoch == 0) {
    impl_->current_epoch = packet.epoch;
  }
  if (packet.epoch != impl_->current_epoch) {
    ++impl_->stats.ignored_datagrams;
    result.status = MulticastAcceptStatus::Ignored;
    return result;
  }

  ++impl_->stats.valid_datagrams;
  if (packet.sequence < impl_->next) {
    ++impl_->stats.duplicates;
    result.status = MulticastAcceptStatus::Duplicate;
    return result;
  }
  const std::uint64_t distance = packet.sequence - impl_->next;
  if (distance >= impl_->slots.size()) {
    ++impl_->stats.out_of_window;
    result.status = MulticastAcceptStatus::OutOfWindow;
    return result;
  }

  Impl::Slot& slot = impl_->slots[packet.sequence % impl_->slots.size()];
  if (slot.occupied) {
    ++impl_->stats.duplicates;
    result.status = MulticastAcceptStatus::Duplicate;
    return result;
  }

  const bool in_order = packet.sequence == impl_->next;
  slot.occupied = true;
  slot.packet = packet;
  impl_->highest = std::max(impl_->highest, packet.sequence);

  while (impl_->next <= impl_->highest && impl_->occupied(impl_->next)) {
    Impl::Slot& ready = impl_->slots[impl_->next % impl_->slots.size()];
    delivered.push_back(ready.packet);
    ready.occupied = false;
    ++impl_->next;
    ++impl_->stats.delivered_events;
    ++result.delivered;
  }
  result.status = in_order ? MulticastAcceptStatus::Accepted : MulticastAcceptStatus::Buffered;
  return result;
}

std::vector<GapRequest> MulticastReorderWindow::gap_requests() const {
  std::vector<GapRequest> requests;
  std::uint64_t sequence = impl_->next;
  std::size_t traversed = 0;
  while (sequence <= impl_->highest && traversed < impl_->slots.size()) {
    if (impl_->occupied(sequence)) {
      ++sequence;
      ++traversed;
      continue;
    }
    GapRequest request{impl_->current_epoch, impl_->config.stream_id, sequence, sequence};
    ++sequence;
    ++traversed;
    while (sequence <= impl_->highest && traversed < impl_->slots.size() &&
           !impl_->occupied(sequence)) {
      request.last_sequence = sequence;
      ++sequence;
      ++traversed;
    }
    requests.push_back(request);
  }
  return requests;
}

std::uint64_t MulticastReorderWindow::expected_sequence() const noexcept { return impl_->next; }
std::uint64_t MulticastReorderWindow::highest_sequence() const noexcept { return impl_->highest; }
std::uint64_t MulticastReorderWindow::epoch() const noexcept { return impl_->current_epoch; }
const MulticastStats& MulticastReorderWindow::stats() const noexcept { return impl_->stats; }

struct MulticastPublisher::Impl {
  explicit Impl(MulticastPublisherConfig input) : config(std::move(input)) {
    if (config.port == 0 || config.first_sequence == 0) {
      throw std::invalid_argument("multicast publisher port and first sequence must be positive");
    }
    destination.sin_family = AF_INET;
    destination.sin_port = htons(config.port);
    destination.sin_addr = multicast_group(config.group);
    descriptor = ::socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    if (descriptor < 0) {
      throw_socket("socket(UDP publisher)");
    }
    try {
      if (::setsockopt(descriptor, IPPROTO_IP, IP_MULTICAST_TTL, &config.ttl,
                       sizeof(config.ttl)) != 0) {
        throw_socket("setsockopt(IP_MULTICAST_TTL)");
      }
      const unsigned char loop = config.loopback ? 1U : 0U;
      if (::setsockopt(descriptor, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop)) != 0) {
        throw_socket("setsockopt(IP_MULTICAST_LOOP)");
      }
      if (!config.interface_address.empty() && config.interface_address != "0.0.0.0") {
        const in_addr interface_address = parse_address(config.interface_address, "multicast interface");
        if (::setsockopt(descriptor, IPPROTO_IP, IP_MULTICAST_IF, &interface_address,
                         sizeof(interface_address)) != 0) {
          throw_socket("setsockopt(IP_MULTICAST_IF)");
        }
      }
    } catch (...) {
      ::close(descriptor);
      descriptor = -1;
      throw;
    }
  }

  ~Impl() {
    if (descriptor >= 0) {
      ::close(descriptor);
    }
  }

  MulticastPublisherConfig config;
  sockaddr_in destination{};
  int descriptor{-1};
  std::uint64_t next{config.first_sequence};
  SocketError error;
};

MulticastPublisher::MulticastPublisher(MulticastPublisherConfig config)
    : impl_(new Impl(std::move(config))) {}
MulticastPublisher::~MulticastPublisher() = default;

bool MulticastPublisher::publish(const MarketEvent& event) noexcept {
  impl_->error.clear();
  if (impl_->next == 0 || impl_->next == std::numeric_limits<std::uint64_t>::max()) {
    impl_->error.set("multicast sequence exhausted");
    return false;
  }
  std::array<std::uint8_t, kMulticastDatagramSize> datagram{};
  if (encode_multicast_datagram(impl_->config.epoch, impl_->config.stream_id, impl_->next, event,
                                datagram.data(), datagram.size()) == 0) {
    impl_->error.set("failed to encode multicast datagram");
    return false;
  }

  ssize_t sent = -1;
  do {
    sent = ::sendto(impl_->descriptor, datagram.data(), datagram.size(), MSG_NOSIGNAL,
                    reinterpret_cast<const sockaddr*>(&impl_->destination),
                    sizeof(impl_->destination));
  } while (sent < 0 && errno == EINTR);
  if (sent < 0) {
    impl_->error.set("sendto(multicast)", errno);
    return false;
  }
  if (static_cast<std::size_t>(sent) != datagram.size()) {
    impl_->error.set("sendto(multicast) returned a short datagram");
    return false;
  }
  ++impl_->next;
  return true;
}

std::uint64_t MulticastPublisher::next_sequence() const noexcept { return impl_->next; }
std::string MulticastPublisher::last_error() const { return impl_->error.message(); }

struct MulticastSubscriber::Impl {
  explicit Impl(MulticastSubscriberConfig input) : config(std::move(input)), reorder(config.reorder) {
    const in_addr group = multicast_group(config.group);
    descriptor = ::socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (descriptor < 0) {
      throw_socket("socket(UDP subscriber)");
    }
    try {
      const int reuse = 1;
      if (::setsockopt(descriptor, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) != 0) {
        throw_socket("setsockopt(SO_REUSEADDR)");
      }
#if defined(__linux__)
      // 内核软件收包时间戳；平台不支持时保持 0，不影响收包。
      (void)::setsockopt(descriptor, SOL_SOCKET, SO_TIMESTAMPNS, &reuse, sizeof(reuse));
#endif
      sockaddr_in bind_address{};
      bind_address.sin_family = AF_INET;
      bind_address.sin_addr.s_addr = htonl(INADDR_ANY);
      bind_address.sin_port = htons(config.port);
      if (::bind(descriptor, reinterpret_cast<const sockaddr*>(&bind_address),
                 sizeof(bind_address)) != 0) {
        throw_socket("bind(UDP subscriber)");
      }
      ip_mreq membership{};
      membership.imr_multiaddr = group;
      membership.imr_interface = parse_address(config.interface_address, "multicast interface");
      if (::setsockopt(descriptor, IPPROTO_IP, IP_ADD_MEMBERSHIP, &membership,
                       sizeof(membership)) != 0) {
        throw_socket("setsockopt(IP_ADD_MEMBERSHIP)");
      }
      sockaddr_in actual_address{};
      socklen_t actual_size = sizeof(actual_address);
      if (::getsockname(descriptor, reinterpret_cast<sockaddr*>(&actual_address),
                        &actual_size) != 0) {
        throw_socket("getsockname(UDP subscriber)");
      }
      bound_port = ntohs(actual_address.sin_port);
    } catch (...) {
      ::close(descriptor);
      descriptor = -1;
      throw;
    }
  }

  ~Impl() {
    if (descriptor >= 0) {
      ::close(descriptor);
    }
  }

  MulticastSubscriberConfig config;
  MulticastReorderWindow reorder;
  int descriptor{-1};
  std::uint16_t bound_port{0};
  std::int64_t last_receive_time_ns{0};
  SocketError error;
};

MulticastSubscriber::MulticastSubscriber(MulticastSubscriberConfig config)
    : impl_(new Impl(std::move(config))) {}
MulticastSubscriber::~MulticastSubscriber() = default;

std::size_t MulticastSubscriber::poll(std::vector<SequencedEvent>& delivered,
                                      std::size_t max_datagrams) {
  delivered.clear();
  impl_->error.clear();
  std::array<std::uint8_t, kMulticastDatagramSize> datagram{};
  std::size_t received = 0;
  while (received < max_datagrams) {
    iovec iov{};
    iov.iov_base = datagram.data();
    iov.iov_len = datagram.size();
    alignas(cmsghdr) std::array<std::byte, CMSG_SPACE(sizeof(timespec))> control{};
    msghdr message{};
    message.msg_iov = &iov;
    message.msg_iovlen = 1;
    message.msg_control = control.data();
    message.msg_controllen = control.size();
    const ssize_t size = ::recvmsg(impl_->descriptor, &message, MSG_DONTWAIT);
    if (size > 0) {
      ++received;
      const std::int64_t receive_time_ns = kernel_receive_time_ns(message);
      impl_->last_receive_time_ns = receive_time_ns;
      impl_->reorder.accept(datagram.data(), static_cast<std::size_t>(size), delivered,
                            receive_time_ns);
      continue;
    }
    if (size == 0) {
      ++received;
      impl_->reorder.accept(datagram.data(), 0, delivered);
      continue;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      break;
    }
    impl_->error.set("recvmsg(multicast)", errno);
    break;
  }
  return delivered.size();
}

std::uint16_t MulticastSubscriber::local_port() const noexcept { return impl_->bound_port; }
std::int64_t MulticastSubscriber::last_receive_time_ns() const noexcept {
  return impl_->last_receive_time_ns;
}
std::string MulticastSubscriber::last_error() const { return impl_->error.message(); }
std::vector<GapRequest> MulticastSubscriber::gap_requests() const {
  return impl_->reorder.gap_requests();
}
const MulticastStats& MulticastSubscriber::stats() const noexcept {
  return impl_->reorder.stats();
}

}  // namespace md::distribution
