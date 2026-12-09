#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace md::custom {

inline constexpr int kDefaultIoTimeoutMs = 1000;

class CustomTcpServer {
 public:
  explicit CustomTcpServer(int io_timeout_ms = kDefaultIoTimeoutMs);
  ~CustomTcpServer();

  CustomTcpServer(const CustomTcpServer&) = delete;
  CustomTcpServer& operator=(const CustomTcpServer&) = delete;

  bool start(std::uint16_t port = 0);
  bool wait_for_peer(int timeout_ms = -1);
  bool send(const std::uint8_t* data, std::size_t size, int timeout_ms = -1);
  bool send(const std::vector<std::uint8_t>& data, int timeout_ms = -1) {
    return send(data.data(), data.size(), timeout_ms);
  }
  // Returns bytes read, zero on timeout, or -1 on closure/error.
  // kernel_time_ns receives the kernel software receive timestamp (CLOCK_REALTIME,
  // via SO_TIMESTAMPNS); it is 0 when the kernel did not attach one.
  std::ptrdiff_t receive(std::uint8_t* data, std::size_t capacity, int timeout_ms = -1,
                         std::int64_t* kernel_time_ns = nullptr);
  void stop() noexcept;

  bool running() const noexcept;
  std::uint16_t port() const noexcept;
  std::int64_t last_receive_time_ns() const noexcept;
  std::string last_error() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

class CustomTcpClient {
 public:
  explicit CustomTcpClient(int io_timeout_ms = kDefaultIoTimeoutMs);
  ~CustomTcpClient();

  CustomTcpClient(const CustomTcpClient&) = delete;
  CustomTcpClient& operator=(const CustomTcpClient&) = delete;

  bool connect(std::uint16_t port);
  bool connect(std::string_view host, std::uint16_t port);
  bool send(const std::uint8_t* data, std::size_t size, int timeout_ms = -1);
  bool send(const std::vector<std::uint8_t>& data, int timeout_ms = -1) {
    return send(data.data(), data.size(), timeout_ms);
  }
  // Returns bytes read, zero on timeout, or -1 on closure/error.
  // kernel_time_ns receives the kernel software receive timestamp (CLOCK_REALTIME,
  // via SO_TIMESTAMPNS); it is 0 when the kernel did not attach one.
  std::ptrdiff_t receive(std::uint8_t* data, std::size_t capacity, int timeout_ms = -1,
                         std::int64_t* kernel_time_ns = nullptr);
  void stop() noexcept;

  bool connected() const noexcept;
  std::int64_t last_receive_time_ns() const noexcept;
  std::string last_error() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md::custom
