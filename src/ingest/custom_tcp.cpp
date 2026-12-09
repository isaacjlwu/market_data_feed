#include "market/ingest/custom_tcp.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <limits>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <system_error>
#include <unistd.h>

#if defined(__linux__)
// 兼容不暴露该常量的 libc 头文件；Linux 上 SCM_TIMESTAMPNS == SO_TIMESTAMPNS。
#ifndef SCM_TIMESTAMPNS
#define SCM_TIMESTAMPNS SO_TIMESTAMPNS
#endif
#endif

namespace md::custom {
namespace {

using Clock = std::chrono::steady_clock;
using Deadline = Clock::time_point;
constexpr int kSocketBufferBytes = 64 * 1024;

void configure_socket(int fd) {
  const int enabled = 1;
  (void)::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled));
  (void)::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &kSocketBufferBytes,
                     sizeof(kSocketBufferBytes));
  (void)::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &kSocketBufferBytes,
                     sizeof(kSocketBufferBytes));
#if defined(__linux__)
  // 内核软件收包时间戳：通过 SCM_TIMESTAMPNS 控制消息随 recvmsg 返回。
  (void)::setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPNS, &enabled, sizeof(enabled));
#endif
}

struct Endpoint {
  int fd{-1};
  int epoll_fd{-1};
  int default_timeout_ms{kDefaultIoTimeoutMs};
  std::int64_t last_receive_time_ns{0};
  std::string last_error;
};

void set_error(Endpoint& endpoint, const char* operation, int error_number) {
  endpoint.last_error = std::string(operation) + ": " +
                        std::error_code(error_number, std::generic_category()).message();
}

void close_endpoint(Endpoint& endpoint) noexcept {
  if (endpoint.fd >= 0) {
    ::close(endpoint.fd);
    endpoint.fd = -1;
  }
  if (endpoint.epoll_fd >= 0) {
    ::close(endpoint.epoll_fd);
    endpoint.epoll_fd = -1;
  }
}

bool set_nonblocking_and_cloexec(int fd) {
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
    return false;
  }
  const int descriptor_flags = ::fcntl(fd, F_GETFD, 0);
  return descriptor_flags >= 0 && ::fcntl(fd, F_SETFD, descriptor_flags | FD_CLOEXEC) == 0;
}

bool create_epoll(Endpoint& endpoint) {
  endpoint.epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
  if (endpoint.epoll_fd < 0) {
    set_error(endpoint, "epoll_create1", errno);
    return false;
  }
  epoll_event event{};
  event.events = EPOLLIN;
  event.data.fd = endpoint.fd;
  if (::epoll_ctl(endpoint.epoll_fd, EPOLL_CTL_ADD, endpoint.fd, &event) < 0) {
    set_error(endpoint, "epoll_ctl(ADD)", errno);
    return false;
  }
  return true;
}

Deadline make_deadline(const Endpoint& endpoint, int timeout_ms) {
  const int effective = timeout_ms >= 0 ? timeout_ms : endpoint.default_timeout_ms;
  return Clock::now() + std::chrono::milliseconds(effective);
}

int remaining_ms(Deadline deadline) {
  const auto now = Clock::now();
  if (now >= deadline) {
    return 0;
  }
  const auto nanoseconds = std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now).count();
  const auto milliseconds = (nanoseconds + 999999) / 1000000;
  return static_cast<int>(std::min<std::int64_t>(
      milliseconds, std::numeric_limits<int>::max()));
}

bool wait_for(Endpoint& endpoint, std::uint32_t events, Deadline deadline,
              const char* timeout_message) {
  epoll_event event{};
  event.events = events;
  event.data.fd = endpoint.fd;
  if (::epoll_ctl(endpoint.epoll_fd, EPOLL_CTL_MOD, endpoint.fd, &event) < 0) {
    set_error(endpoint, "epoll_ctl(MOD)", errno);
    return false;
  }

  epoll_event ready[4]{};
  while (true) {
    const int result = ::epoll_wait(endpoint.epoll_fd, ready, 4, remaining_ms(deadline));
    if (result > 0) {
      return true;
    }
    if (result == 0) {
      endpoint.last_error = timeout_message;
      return false;
    }
    if (errno != EINTR) {
      set_error(endpoint, "epoll_wait", errno);
      return false;
    }
  }
}

bool send_all(Endpoint& endpoint, const std::uint8_t* data, std::size_t size, int timeout_ms) {
  endpoint.last_error.clear();
  if (endpoint.fd < 0) {
    endpoint.last_error = "socket is not connected";
    return false;
  }
  if (data == nullptr && size != 0) {
    endpoint.last_error = "send buffer is null";
    return false;
  }

  const Deadline deadline = make_deadline(endpoint, timeout_ms);
  std::size_t offset = 0;
  while (offset < size) {
    const ssize_t written = ::send(endpoint.fd, data + offset, size - offset, MSG_NOSIGNAL);
    if (written > 0) {
      offset += static_cast<std::size_t>(written);
      continue;
    }
    if (written == 0) {
      endpoint.last_error = "send returned zero";
      return false;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      if (!wait_for(endpoint, EPOLLOUT, deadline, "send timed out")) {
        return false;
      }
      continue;
    }
    set_error(endpoint, "send", errno);
    return false;
  }
  return true;
}

std::ptrdiff_t receive_some(Endpoint& endpoint, std::uint8_t* data, std::size_t capacity,
                            int timeout_ms, std::int64_t* kernel_time_ns) {
  endpoint.last_error.clear();
  if (kernel_time_ns != nullptr) {
    *kernel_time_ns = 0;
  }
  if (endpoint.fd < 0) {
    endpoint.last_error = "socket is not connected";
    return -1;
  }
  if (data == nullptr && capacity != 0) {
    endpoint.last_error = "receive buffer is null";
    return -1;
  }
  if (capacity == 0) {
    return 0;
  }

  const Deadline deadline = make_deadline(endpoint, timeout_ms);
  while (true) {
    iovec iov{};
    iov.iov_base = data;
    iov.iov_len = capacity;
    alignas(cmsghdr) std::array<std::byte, CMSG_SPACE(sizeof(timespec))> control{};
    msghdr message{};
    message.msg_iov = &iov;
    message.msg_iovlen = 1;
    message.msg_control = control.data();
    message.msg_controllen = control.size();

    const ssize_t received = ::recvmsg(endpoint.fd, &message, 0);
    if (received > 0) {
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
      endpoint.last_receive_time_ns = stamp_ns;
      if (kernel_time_ns != nullptr) {
        *kernel_time_ns = stamp_ns;
      }
      return static_cast<std::ptrdiff_t>(received);
    }
    if (received == 0) {
      endpoint.last_error = "peer closed the connection";
      return -1;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      if (!wait_for(endpoint, EPOLLIN, deadline, "receive timed out")) {
        return endpoint.last_error == "receive timed out" ? 0 : -1;
      }
      continue;
    }
    set_error(endpoint, "recvmsg", errno);
    return -1;
  }
}

}  // namespace

struct CustomTcpServer::Impl {
  Endpoint listener;
  Endpoint peer;
  bool active{false};
  std::uint16_t bound_port{0};

  bool ensure_peer(int timeout_ms) {
    if (peer.fd >= 0) {
      return true;
    }
    if (!active || listener.fd < 0) {
      listener.last_error = "server is not running";
      return false;
    }

    listener.last_error.clear();
    const Deadline deadline = make_deadline(listener, timeout_ms);
    while (true) {
      const int accepted = ::accept(listener.fd, nullptr, nullptr);
      if (accepted >= 0) {
        if (!set_nonblocking_and_cloexec(accepted)) {
          const int error_number = errno;
          ::close(accepted);
          set_error(listener, "fcntl(accepted)", error_number);
          return false;
        }
        configure_socket(accepted);
        peer.fd = accepted;
        if (!create_epoll(peer)) {
          listener.last_error = peer.last_error;
          close_endpoint(peer);
          return false;
        }
        close_endpoint(listener);
        return true;
      }
      if (errno == EINTR) {
        continue;
      }
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        if (!wait_for(listener, EPOLLIN, deadline, "accept timed out")) {
          return false;
        }
        continue;
      }
      set_error(listener, "accept", errno);
      return false;
    }
  }
};

struct CustomTcpClient::Impl {
  Endpoint endpoint;
  bool connected{false};
};

CustomTcpServer::CustomTcpServer(int io_timeout_ms) : impl_(new Impl) {
  impl_->listener.default_timeout_ms = std::max(0, io_timeout_ms);
  impl_->peer.default_timeout_ms = impl_->listener.default_timeout_ms;
}

CustomTcpServer::~CustomTcpServer() { stop(); }

bool CustomTcpServer::start(std::uint16_t port) {
  if (impl_->active) {
    impl_->listener.last_error = "server is already running";
    return false;
  }
  stop();
  impl_->listener.last_error.clear();
  impl_->listener.fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (impl_->listener.fd < 0) {
    set_error(impl_->listener, "socket", errno);
    return false;
  }

  const int enabled = 1;
  if (::setsockopt(impl_->listener.fd, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)) < 0) {
    set_error(impl_->listener, "setsockopt(SO_REUSEADDR)", errno);
    close_endpoint(impl_->listener);
    return false;
  }

  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(port);
  if (::bind(impl_->listener.fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
    set_error(impl_->listener, "bind", errno);
    close_endpoint(impl_->listener);
    return false;
  }
  if (::listen(impl_->listener.fd, 1) < 0) {
    set_error(impl_->listener, "listen", errno);
    close_endpoint(impl_->listener);
    return false;
  }
  socklen_t address_size = sizeof(address);
  if (::getsockname(impl_->listener.fd, reinterpret_cast<sockaddr*>(&address), &address_size) < 0) {
    set_error(impl_->listener, "getsockname", errno);
    close_endpoint(impl_->listener);
    return false;
  }
  if (!create_epoll(impl_->listener)) {
    close_endpoint(impl_->listener);
    return false;
  }
  impl_->bound_port = ntohs(address.sin_port);
  impl_->active = true;
  return true;
}

bool CustomTcpServer::wait_for_peer(int timeout_ms) { return impl_->ensure_peer(timeout_ms); }

bool CustomTcpServer::send(const std::uint8_t* data, std::size_t size, int timeout_ms) {
  if (!impl_->ensure_peer(timeout_ms)) {
    return false;
  }
  return send_all(impl_->peer, data, size, timeout_ms);
}

std::ptrdiff_t CustomTcpServer::receive(std::uint8_t* data, std::size_t capacity, int timeout_ms,
                                        std::int64_t* kernel_time_ns) {
  if (!impl_->ensure_peer(timeout_ms)) {
    return -1;
  }
  return receive_some(impl_->peer, data, capacity, timeout_ms, kernel_time_ns);
}

void CustomTcpServer::stop() noexcept {
  close_endpoint(impl_->peer);
  close_endpoint(impl_->listener);
  impl_->active = false;
  impl_->bound_port = 0;
}

bool CustomTcpServer::running() const noexcept { return impl_->active; }
std::uint16_t CustomTcpServer::port() const noexcept { return impl_->bound_port; }
std::int64_t CustomTcpServer::last_receive_time_ns() const noexcept {
  return impl_->peer.last_receive_time_ns;
}

std::string CustomTcpServer::last_error() const {
  if (!impl_->peer.last_error.empty()) {
    return impl_->peer.last_error;
  }
  return impl_->listener.last_error;
}

CustomTcpClient::CustomTcpClient(int io_timeout_ms) : impl_(new Impl) {
  impl_->endpoint.default_timeout_ms = std::max(0, io_timeout_ms);
}

CustomTcpClient::~CustomTcpClient() { stop(); }

bool CustomTcpClient::connect(std::uint16_t port) { return connect("127.0.0.1", port); }

bool CustomTcpClient::connect(std::string_view host, std::uint16_t port) {
  if (impl_->connected) {
    impl_->endpoint.last_error = "client is already connected";
    return false;
  }
  stop();
  impl_->endpoint.last_error.clear();
  if (host != "127.0.0.1" && host != "localhost") {
    impl_->endpoint.last_error = "only IPv4 loopback connections are supported";
    return false;
  }

  impl_->endpoint.fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (impl_->endpoint.fd < 0) {
    set_error(impl_->endpoint, "socket", errno);
    return false;
  }
  if (!create_epoll(impl_->endpoint)) {
    close_endpoint(impl_->endpoint);
    return false;
  }
  configure_socket(impl_->endpoint.fd);

  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(port);
  const int result = ::connect(impl_->endpoint.fd, reinterpret_cast<sockaddr*>(&address), sizeof(address));
  if (result < 0 && errno != EINPROGRESS) {
    set_error(impl_->endpoint, "connect", errno);
    close_endpoint(impl_->endpoint);
    return false;
  }
  if (result < 0) {
    const Deadline deadline = make_deadline(impl_->endpoint, -1);
    if (!wait_for(impl_->endpoint, EPOLLOUT, deadline, "connect timed out")) {
      close_endpoint(impl_->endpoint);
      return false;
    }
    int socket_error = 0;
    socklen_t error_size = sizeof(socket_error);
    if (::getsockopt(impl_->endpoint.fd, SOL_SOCKET, SO_ERROR, &socket_error, &error_size) < 0) {
      set_error(impl_->endpoint, "getsockopt(SO_ERROR)", errno);
      close_endpoint(impl_->endpoint);
      return false;
    }
    if (socket_error != 0) {
      set_error(impl_->endpoint, "connect", socket_error);
      close_endpoint(impl_->endpoint);
      return false;
    }
  }
  epoll_event event{};
  event.events = EPOLLIN;
  event.data.fd = impl_->endpoint.fd;
  if (::epoll_ctl(impl_->endpoint.epoll_fd, EPOLL_CTL_MOD, impl_->endpoint.fd, &event) < 0) {
    set_error(impl_->endpoint, "epoll_ctl(MOD)", errno);
    close_endpoint(impl_->endpoint);
    return false;
  }
  impl_->connected = true;
  return true;
}

bool CustomTcpClient::send(const std::uint8_t* data, std::size_t size, int timeout_ms) {
  return send_all(impl_->endpoint, data, size, timeout_ms);
}

std::ptrdiff_t CustomTcpClient::receive(std::uint8_t* data, std::size_t capacity, int timeout_ms,
                                        std::int64_t* kernel_time_ns) {
  return receive_some(impl_->endpoint, data, capacity, timeout_ms, kernel_time_ns);
}

void CustomTcpClient::stop() noexcept {
  close_endpoint(impl_->endpoint);
  impl_->connected = false;
}

bool CustomTcpClient::connected() const noexcept { return impl_->connected; }
std::int64_t CustomTcpClient::last_receive_time_ns() const noexcept {
  return impl_->endpoint.last_receive_time_ns;
}
std::string CustomTcpClient::last_error() const { return impl_->endpoint.last_error; }

}  // namespace md::custom
