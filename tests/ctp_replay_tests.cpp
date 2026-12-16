// Host-side tests for the CTP replay tooling (no live market / no SDK needed):
//   1. pcap -> TCP reassembly: out-of-order + duplicate segments in one flow
//      reconstruct the exact original byte stream; unrelated traffic is ignored.
//   2. ctp_replay_bridge loopback: a recorded byte file is served over TCP to a
//      local client and the client receives every byte in order.

#include <market/ctp_replay/pcap_tcp_reassembly.h>
#include <market/ctp_replay/replay_bridge.h>
#include <market/dpdk/moldudp_codec.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

#define CHECK(expression) do { if (!(expression)) throw std::runtime_error(#expression); } while (false)

void test_reassembly_roundtrip() {
  // 200-byte original stream.
  std::vector<std::uint8_t> original(200);
  for (std::size_t i = 0; i < original.size(); ++i)
    original[i] = static_cast<std::uint8_t>(i * 7 + 3);

  constexpr std::uint32_t kFrontIp = 0x0a000001;   // 10.0.0.1
  constexpr std::uint16_t kFrontPort = 7171;
  constexpr std::uint32_t kClientIp = 0x0a000002;  // 10.0.0.2
  constexpr std::uint16_t kClientPort = 55000;
  constexpr std::uint32_t kIsn = 1000;
  const std::array<std::uint8_t, 6> kFmac{0x00, 0x11, 0x22, 0x33, 0x44, 0x55};
  const std::array<std::uint8_t, 6> kCmac{0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb};

  // Split into 4 segments covering [0,50) [50,120) [120,170) [170,200).
  struct Piece {
    std::size_t off;
    std::size_t len;
  };
  const std::vector<Piece> pieces = {{0, 50}, {50, 70}, {120, 50}, {170, 30}};
  auto make_frame = [&](std::size_t idx, bool front_to_client) {
    const auto& p = pieces[idx];
    const auto* data = original.data() + p.off;
    const std::uint32_t seq = kIsn + static_cast<std::uint32_t>(p.off);
    if (front_to_client) {
      return md::moldudp::build_ethernet_ipv4_tcp(kCmac, kFmac, kFrontIp, kClientIp,
                                                   kFrontPort, kClientPort, seq,
                                                   std::span<const std::uint8_t>(data, p.len));
    }
    return md::moldudp::build_ethernet_ipv4_tcp(kFmac, kCmac, kClientIp, kFrontIp,
                                                 kClientPort, kFrontPort, seq,
                                                 std::span<const std::uint8_t>(data, p.len));
  };

  // Build the pcap: emit segments out of order [2,0,3,1] plus a duplicate of
  // segment 0, plus an unrelated client->front frame and a UDP frame (both must
  // be ignored for front-to-client reassembly).
  std::vector<std::uint8_t> pcap;
  md::moldudp::write_pcap_global_header(pcap);
  const std::vector<int> emit_order = {2, 0, 3, 1, 0};  // segment 0 duplicated
  std::uint32_t ts = 0;
  for (int idx : emit_order) {
    auto frame = make_frame(static_cast<std::size_t>(idx), true);
    md::moldudp::write_pcap_record(pcap, ts++, 0, frame);
  }
  // client->front frame (different direction): must be filtered out.
  auto reverse = make_frame(0, false);
  md::moldudp::write_pcap_record(pcap, ts++, 0, reverse);
  // UDP frame: must be ignored by the TCP parser.
  auto udp = md::moldudp::build_ethernet_ipv4_udp(kCmac, kFmac, kFrontIp, kClientIp,
                                                   kFrontPort, kClientPort,
                                                   std::span<const std::uint8_t>(original.data(), 10));
  md::moldudp::write_pcap_record(pcap, ts++, 0, udp);

  md::ctp_replay::ReassembleStats stats;
  auto out = md::ctp_replay::reassemble_tcp_stream(pcap, kFrontIp, kFrontPort,
                                                   md::ctp_replay::Direction::FrontToClient,
                                                   stats);
  CHECK(out == original);
  CHECK(stats.gaps == 0);
  CHECK(stats.bytes_out == original.size());
  CHECK(stats.tcp_packets == emit_order.size() + 1);  // +1 reverse frame is TCP
  CHECK(stats.matching_packets == emit_order.size());
  CHECK(stats.duplicate_bytes == pieces[0].len);  // the duplicated segment 0

  // Reverse direction extracts only the client->front frame.
  md::ctp_replay::ReassembleStats rev_stats;
  auto rev = md::ctp_replay::reassemble_tcp_stream(pcap, kFrontIp, kFrontPort,
                                                   md::ctp_replay::Direction::ClientToFront,
                                                   rev_stats);
  CHECK(rev.size() == pieces[0].len);
  std::printf("[ctp_replay] reassembly: %zu bytes, duplicates=%llu, gaps=%llu\n",
              out.size(), static_cast<unsigned long long>(stats.duplicate_bytes),
              static_cast<unsigned long long>(stats.gaps));
}

std::uint16_t pick_free_port() {
  int s = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = 0;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  ::bind(s, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
  socklen_t len = sizeof(addr);
  ::getsockname(s, reinterpret_cast<sockaddr*>(&addr), &len);
  const std::uint16_t port = ntohs(addr.sin_port);
  ::close(s);
  return port;
}

void test_bridge_loopback() {
  const std::size_t kBytes = 65536;
  std::vector<std::uint8_t> payload(kBytes);
  for (std::size_t i = 0; i < payload.size(); ++i)
    payload[i] = static_cast<std::uint8_t>((i * 31 + 17) & 0xff);
  const std::string path = "/tmp/ctp_replay_loopback.bin";
  {
    std::ofstream f(path, std::ios::binary);
    f.write(reinterpret_cast<const char*>(payload.data()),
            static_cast<std::streamsize>(payload.size()));
  }

  const std::uint16_t port = pick_free_port();
  std::thread server([&] {
    md::ctp_replay::run_replay_server("127.0.0.1", port, path, 0);
  });

  // Client: connect with retries until the listener is ready.
  int client = -1;
  for (int attempt = 0; attempt < 100 && client < 0; ++attempt) {
    client = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (::connect(client, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      ::close(client);
      client = -1;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  }
  CHECK(client >= 0);

  std::vector<std::uint8_t> received;
  received.reserve(kBytes);
  char buf[8192];
  while (true) {
    const ssize_t n = ::read(client, buf, sizeof(buf));
    if (n <= 0) break;
    received.insert(received.end(), buf, buf + n);
  }
  ::close(client);
  if (server.joinable()) server.join();
  CHECK(received == payload);
  std::printf("[ctp_replay] loopback: delivered %zu bytes in order\n", received.size());
}

}  // namespace

int main() {
  try {
    test_reassembly_roundtrip();
    test_bridge_loopback();
    std::cout << "ctp_replay_tests: PASS\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "ctp_replay_tests: FAIL: " << error.what() << '\n';
    return 1;
  }
}
