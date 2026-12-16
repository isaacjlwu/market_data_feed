#pragma once

// CTP replay bridge: serves a recorded front->client FTD byte stream over a
// plain TCP connection so an unmodified CTP SDK (openctp_md, pointed at this
// bridge via front_address) parses and normalizes it offline. The bridge paces
// the byte stream to a configurable rate so SDK ingress latency is measured
// under realistic arrival timing.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace md::ctp_replay {

inline constexpr std::size_t kTcpMss = 1460;

// Write all of `bytes` to socket `fd`, paced to `rate_bps` bits per second
// (0 = send as fast as the kernel accepts). Returns the number of bytes written
// (== bytes.size() on success). Throws on a fatal write error.
inline std::uint64_t stream_bytes(int fd, const std::vector<std::uint8_t>& bytes,
                                  std::uint64_t rate_bps) {
  std::uint64_t sent = 0;
  const auto start = std::chrono::steady_clock::now();
  while (sent < bytes.size()) {
    const std::size_t chunk = std::min<std::size_t>(kTcpMss, bytes.size() - sent);
    const ssize_t w = ::write(fd, bytes.data() + sent, chunk);
    if (w <= 0) throw std::runtime_error("replay bridge write failed");
    sent += static_cast<std::uint64_t>(w);
    if (rate_bps == 0) continue;
    // Target wall-clock for `sent` bytes at rate_bps; sleep off any lead.
    const std::uint64_t target_ns = (sent * 8ULL * 1000000000ULL) / rate_bps;
    const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - start);
    const auto elapsed_ns = static_cast<std::uint64_t>(elapsed.count());
    if (elapsed_ns < target_ns) {
      std::this_thread::sleep_for(std::chrono::nanoseconds(target_ns - elapsed_ns));
    }
  }
  return sent;
}

// Bind to bind_ip:port, accept exactly one client, stream the contents of
// bytes_path at rate_bps, then close. Blocks until the client disconnects after
// the stream finishes (a short lingering read lets the peer ACK).
inline void run_replay_server(const std::string& bind_ip, std::uint16_t port,
                              const std::string& bytes_path, std::uint64_t rate_bps) {
  int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) throw std::runtime_error("socket() failed");
  int yes = 1;
  ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  if (::inet_pton(AF_INET, bind_ip.c_str(), &addr.sin_addr) != 1)
    throw std::runtime_error("invalid bind_ip: " + bind_ip);
  if (::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0)
    throw std::runtime_error("bind failed");
  if (::listen(listen_fd, 1) != 0) throw std::runtime_error("listen failed");

  const int client = ::accept(listen_fd, nullptr, nullptr);
  ::close(listen_fd);
  if (client < 0) throw std::runtime_error("accept failed");

  std::vector<uint8_t> bytes;
  {
    FILE* f = std::fopen(bytes_path.c_str(), "rb");
    if (f == nullptr) throw std::runtime_error("cannot open bytes file: " + bytes_path);
    std::fseek(f, 0, SEEK_END);
    const long sz = std::ftell(f);
    std::fseek(f, 0, SEEK_SET);
    if (sz > 0) {
      bytes.resize(static_cast<std::size_t>(sz));
      if (std::fread(bytes.data(), 1, bytes.size(), f) != bytes.size())
        throw std::runtime_error("short read on bytes file");
    }
    std::fclose(f);
  }
  stream_bytes(client, bytes, rate_bps);
  ::shutdown(client, SHUT_WR);
  char drain[1024];
  while (::read(client, drain, sizeof(drain)) > 0) {
  }  // let the peer finish ACKing before closing
  ::close(client);
}

}  // namespace md::ctp_replay
