// Extract the CTP front->client (or client->front) TCP byte stream from a pcap
// recording of an OpenCTP session. The output is the raw ordered FTD byte
// stream that apps/ctp_replay_bridge.cpp replays to a CTP SDK instance.
//
// Usage:
//   extract_ctp_frames --in openctp_md.pcap --out ctp_stream.bin
//       --front-ip 122.51.139.118 --front-port 7171 [--direction front-to-client]

#include <market/ctp_replay/pcap_tcp_reassembly.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

namespace {

std::string_view flag_value(int argc, char** argv, std::string_view key,
                            std::string_view def = {}) {
  const std::string eq = std::string("--") + std::string(key) + "=";
  const std::string bare = std::string("--") + std::string(key);
  for (int i = 1; i < argc; ++i) {
    std::string_view a = argv[i];
    if (a.rfind(eq, 0) == 0) return a.substr(eq.size());
    if (a == bare && i + 1 < argc) return argv[i + 1];
  }
  return def;
}

std::uint32_t parse_ipv4(std::string_view s) {
  std::uint32_t out = 0;
  int part = 0;
  std::uint32_t acc = 0;
  for (char c : s) {
    if (c == '.') {
      out = (out << 8) | (acc & 0xff);
      acc = 0;
      ++part;
    } else if (c >= '0' && c <= '9') {
      acc = acc * 10 + static_cast<std::uint32_t>(c - '0');
    }
  }
  out = (out << 8) | (acc & 0xff);
  return part == 3 ? out : 0;
}

}  // namespace

int main(int argc, char** argv) {
  const std::string in(flag_value(argc, argv, "in"));
  const std::string out(flag_value(argc, argv, "out"));
  const std::string front_ip_s(flag_value(argc, argv, "front-ip"));
  const std::string front_port_s(flag_value(argc, argv, "front-port"));
  const std::string dir_s(flag_value(argc, argv, "direction", "front-to-client"));
  if (in.empty() || out.empty() || front_ip_s.empty() || front_port_s.empty()) {
    std::cerr << "usage: extract_ctp_frames --in <pcap> --out <bytes> "
                 "--front-ip <ip> --front-port <port> [--direction front-to-client|client-to-front]\n";
    return 2;
  }
  const std::uint32_t front_ip = parse_ipv4(front_ip_s);
  const auto front_port = static_cast<std::uint16_t>(std::stoul(front_port_s));
  const md::ctp_replay::Direction dir =
      dir_s == "client-to-front" ? md::ctp_replay::Direction::ClientToFront
                                  : md::ctp_replay::Direction::FrontToClient;

  std::ifstream f(in, std::ios::binary);
  if (!f) {
    std::cerr << "error: cannot open " << in << '\n';
    return 1;
  }
  std::vector<std::uint8_t> pcap((std::istreambuf_iterator<char>(f)),
                                 std::istreambuf_iterator<char>());

  md::ctp_replay::ReassembleStats stats;
  auto bytes = md::ctp_replay::reassemble_tcp_stream(pcap, front_ip, front_port, dir, stats);

  std::ofstream o(out, std::ios::binary);
  if (!o) {
    std::cerr << "error: cannot write " << out << '\n';
    return 1;
  }
  if (!bytes.empty()) o.write(reinterpret_cast<const char*>(bytes.data()),
                              static_cast<std::streamsize>(bytes.size()));
  o.close();
  std::printf(
      "{\"out\":\"%s\",\"packets_total\":%llu,\"tcp_packets\":%llu,"
      "\"matching_packets\":%llu,\"segments_with_payload\":%llu,"
      "\"bytes_out\":%llu,\"duplicate_bytes\":%llu,\"gaps\":%llu,\"gap_bytes\":%llu}\n",
      out.c_str(), static_cast<unsigned long long>(stats.packets_total),
      static_cast<unsigned long long>(stats.tcp_packets),
      static_cast<unsigned long long>(stats.matching_packets),
      static_cast<unsigned long long>(stats.segments_with_payload),
      static_cast<unsigned long long>(stats.bytes_out),
      static_cast<unsigned long long>(stats.duplicate_bytes),
      static_cast<unsigned long long>(stats.gaps),
      static_cast<unsigned long long>(stats.gap_bytes));
  return stats.gaps > 0 ? 3 : 0;
}
