#pragma once

// MoldUDP64 framing + Ethernet/IPv4/UDP packet codec.
//
// Pure, dependency-free helpers shared by:
//   * apps/itch_to_moldudp_pcap.cpp  (ITCH raw -> MoldUDP64 -> pcap)
//   * apps/dpdk_md_feed.cpp          (DPDK RX: strip frames, parse MoldUDP64)
//   * tests/moldudp_tests.cpp        (round-trip correctness on this machine,
//                                      without any DPDK hardware)
//
// All multi-byte integers on the wire are big-endian (network byte order).
// Parsing is bounds-checked: malformed input returns a status, never reads
// out of range.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace md::moldudp {

// ---- Big-endian read helpers ----------------------------------------------

inline std::uint16_t read_u16_be(const std::uint8_t* p) {
  return static_cast<std::uint16_t>((static_cast<std::uint16_t>(p[0]) << 8) |
                                    static_cast<std::uint16_t>(p[1]));
}
inline std::uint32_t read_u32_be(const std::uint8_t* p) {
  return (static_cast<std::uint32_t>(p[0]) << 24) |
         (static_cast<std::uint32_t>(p[1]) << 16) |
         (static_cast<std::uint32_t>(p[2]) << 8) |
         static_cast<std::uint32_t>(p[3]);
}
inline std::uint64_t read_u64_be(const std::uint8_t* p) {
  return (static_cast<std::uint64_t>(read_u32_be(p)) << 32) |
         static_cast<std::uint64_t>(read_u32_be(p + 4));
}

inline void write_u16_be(std::uint8_t* p, std::uint16_t v) {
  p[0] = static_cast<std::uint8_t>(v >> 8);
  p[1] = static_cast<std::uint8_t>(v & 0xff);
}
inline void write_u32_be(std::uint8_t* p, std::uint32_t v) {
  p[0] = static_cast<std::uint8_t>(v >> 24);
  p[1] = static_cast<std::uint8_t>((v >> 16) & 0xff);
  p[2] = static_cast<std::uint8_t>((v >> 8) & 0xff);
  p[3] = static_cast<std::uint8_t>(v & 0xff);
}
inline void write_u64_be(std::uint8_t* p, std::uint64_t v) {
  write_u32_be(p, static_cast<std::uint32_t>(v >> 32));
  write_u32_be(p + 4, static_cast<std::uint32_t>(v & 0xffffffff));
}

// ---- MoldUDP64 ------------------------------------------------------------

inline constexpr std::size_t kMoldudpHeaderSize = 20;  // 10 + 8 + 2
inline constexpr std::size_t kMoldudpMsgLenSize = 2;

struct MoldudpHeader {
  std::array<char, 10> session{};
  std::uint64_t sequence{0};   // sequence number of the first message
  std::uint16_t message_count{0};
};

struct MoldudpMsgView {
  std::uint64_t sequence{0};   // per-message sequence (header.sequence + index)
  std::span<const std::uint8_t> body{};
};

enum class MoldudpStatus {
  Ok = 0,
  TruncatedHeader,
  TruncatedMessage,
  BadMessageCount,
};

// Parse one MoldUDP64 datagram payload (UDP payload, no Eth/IP/UDP headers).
inline MoldudpStatus parse_moldudp(std::span<const std::uint8_t> payload,
                                   MoldudpHeader& header,
                                   std::vector<MoldudpMsgView>& messages) {
  if (payload.size() < kMoldudpHeaderSize) return MoldudpStatus::TruncatedHeader;
  std::copy_n(payload.data(), header.session.size(), header.session.begin());
  header.sequence = read_u64_be(payload.data() + 10);
  header.message_count = read_u16_be(payload.data() + 18);
  messages.clear();

  std::size_t offset = kMoldudpHeaderSize;
  for (std::uint32_t i = 0; i < header.message_count; ++i) {
    if (offset + kMoldudpMsgLenSize > payload.size()) return MoldudpStatus::TruncatedMessage;
    const std::uint16_t len = read_u16_be(payload.data() + offset);
    offset += kMoldudpMsgLenSize;
    if (offset + len > payload.size()) return MoldudpStatus::TruncatedMessage;
    messages.push_back(MoldudpMsgView{header.sequence + i,
                                      payload.subspan(offset, len)});
    offset += len;
  }
  return MoldudpStatus::Ok;
}

// Build one MoldUDP64 datagram payload. `start_sequence` is the sequence of
// `bodies[0]`. Returns empty vector if bodies is empty (caller decides whether
// to emit a zero-count heartbeat).
inline std::vector<std::uint8_t> build_moldudp(std::string_view session,
                                               std::uint64_t start_sequence,
                                               const std::vector<std::span<const std::uint8_t>>& bodies) {
  std::vector<std::uint8_t> out;
  out.resize(kMoldudpHeaderSize);
  std::array<char, 10> sess{};
  const std::size_t n = std::min(session.size(), sess.size());
  std::copy_n(session.begin(), static_cast<std::ptrdiff_t>(n), sess.begin());
  std::copy_n(sess.begin(), static_cast<std::ptrdiff_t>(sess.size()), out.begin());
  write_u64_be(out.data() + 10, start_sequence);
  write_u16_be(out.data() + 18, static_cast<std::uint16_t>(bodies.size()));
  for (const auto& body : bodies) {
    const std::size_t pos = out.size();
    out.resize(pos + kMoldudpMsgLenSize + body.size());
    write_u16_be(out.data() + pos, static_cast<std::uint16_t>(body.size()));
    std::copy(body.begin(), body.end(), out.begin() + static_cast<std::ptrdiff_t>(pos + kMoldudpMsgLenSize));
  }
  return out;
}

// ---- Ethernet / IPv4 / UDP framing ----------------------------------------

inline constexpr std::uint16_t kEthertypeIpv4 = 0x0800;
inline constexpr std::uint8_t kIpProtoUdp = 17;
inline constexpr std::size_t kEthHeaderSize = 14;   // dst(6)+src(6)+ethertype(2)
inline constexpr std::size_t kIpv4HeaderSize = 20;  // no options
inline constexpr std::size_t kUdpHeaderSize = 8;

// UDP destination port of an Ethernet/IPv4/UDP frame, or std::nullopt if the
// frame is not IPv4/UDP. Used by the DPDK receiver to filter on the configured
// feed port before stripping headers.
inline std::optional<std::uint16_t> udp_dst_port(std::span<const std::uint8_t> packet) {
  if (packet.size() < kEthHeaderSize + kIpv4HeaderSize + kUdpHeaderSize) return std::nullopt;
  if (read_u16_be(packet.data() + 12) != kEthertypeIpv4) return std::nullopt;
  const std::uint8_t* ip = packet.data() + kEthHeaderSize;
  if ((ip[0] >> 4) != 4) return std::nullopt;
  const std::uint8_t ihl = static_cast<std::uint8_t>((ip[0] & 0x0f) * 4);
  if (ihl < kIpv4HeaderSize || ip[9] != kIpProtoUdp) return std::nullopt;
  const std::size_t udp = kEthHeaderSize + ihl;
  if (packet.size() < udp + kUdpHeaderSize) return std::nullopt;
  return read_u16_be(packet.data() + udp + 2);
}

// Strip Ethernet + IPv4 + UDP headers; returns the UDP payload span, or
// std::nullopt if the frame is truncated or not IPv4/UDP.
inline std::optional<std::span<const std::uint8_t>> strip_l2_l3_l4(
    std::span<const std::uint8_t> packet) {
  if (packet.size() < kEthHeaderSize + kIpv4HeaderSize + kUdpHeaderSize) return std::nullopt;
  if (read_u16_be(packet.data() + 12) != kEthertypeIpv4) return std::nullopt;
  const std::uint8_t* ip = packet.data() + kEthHeaderSize;
  if ((ip[0] >> 4) != 4) return std::nullopt;
  const std::uint8_t ihl = static_cast<std::uint8_t>((ip[0] & 0x0f) * 4);
  if (ihl < kIpv4HeaderSize) return std::nullopt;
  if (ip[9] != kIpProtoUdp) return std::nullopt;
  const std::uint16_t ip_total_len = read_u16_be(ip + 2);
  if (packet.size() < kEthHeaderSize + ip_total_len) return std::nullopt;
  const std::uint8_t* udp = ip + ihl;
  const std::uint16_t udp_len = read_u16_be(udp + 4);
  if (udp_len < kUdpHeaderSize) return std::nullopt;
  const std::size_t payload_offset = kEthHeaderSize + ihl + kUdpHeaderSize;
  if (packet.size() < payload_offset + (udp_len - kUdpHeaderSize)) return std::nullopt;
  return packet.subspan(payload_offset, udp_len - kUdpHeaderSize);
}

// RFC 1071 Internet checksum. A zero IPv4 header checksum is invalid on the
// wire: L3-aware middleboxes (cloud VPC virtual routers do MAC/IP translation)
// silently drop such frames, even though pcap readers and net_pcap accept them.
inline std::uint16_t internet_checksum(const std::uint8_t* data, std::size_t len) {
  std::uint32_t sum = 0;
  for (std::size_t i = 0; i + 1 < len; i += 2)
    sum += static_cast<std::uint32_t>((data[i] << 8) | data[i + 1]);
  if (len & 1) sum += static_cast<std::uint32_t>(data[len - 1] << 8);
  while (sum >> 16) sum = (sum & 0xffff) + (sum >> 16);
  return static_cast<std::uint16_t>(~sum);
}

// Build a full Ethernet/IPv4/UDP frame carrying `udp_payload`. Both checksums
// are computed: cloud VPC switches validate the IPv4 header (and often the UDP
// pseudo-header) before forwarding, so leaving them zero black-holes the frame.
inline std::vector<std::uint8_t> build_ethernet_ipv4_udp(
    const std::array<std::uint8_t, 6>& dst_mac,
    const std::array<std::uint8_t, 6>& src_mac,
    std::uint32_t src_ip, std::uint32_t dst_ip,
    std::uint16_t src_port, std::uint16_t dst_port,
    std::span<const std::uint8_t> udp_payload) {
  const std::size_t udp_len = kUdpHeaderSize + udp_payload.size();
  const std::size_t ip_len = kIpv4HeaderSize + udp_len;
  const std::size_t total = kEthHeaderSize + ip_len;
  std::vector<std::uint8_t> out(total, 0);
  std::uint8_t* p = out.data();
  // Ethernet
  std::copy(dst_mac.begin(), dst_mac.end(), p);
  std::copy(src_mac.begin(), src_mac.end(), p + 6);
  write_u16_be(p + 12, kEthertypeIpv4);
  // IPv4
  std::uint8_t* ip = p + kEthHeaderSize;
  ip[0] = 0x45;                          // version 4, IHL 5
  ip[1] = 0;                             // DSCP/ECN
  write_u16_be(ip + 2, static_cast<std::uint16_t>(ip_len));
  write_u16_be(ip + 4, 0);               // identification
  write_u16_be(ip + 6, 0);               // flags/fragment
  ip[8] = 64;                            // TTL
  ip[9] = kIpProtoUdp;
  write_u16_be(ip + 10, 0);              // header checksum placeholder
  write_u32_be(ip + 12, src_ip);
  write_u32_be(ip + 16, dst_ip);
  write_u16_be(ip + 10, internet_checksum(ip, kIpv4HeaderSize));
  // UDP
  std::uint8_t* udp = ip + kIpv4HeaderSize;
  write_u16_be(udp + 0, src_port);
  write_u16_be(udp + 2, dst_port);
  write_u16_be(udp + 4, static_cast<std::uint16_t>(udp_len));
  write_u16_be(udp + 6, 0);              // checksum placeholder
  std::copy(udp_payload.begin(), udp_payload.end(), udp + kUdpHeaderSize);
  // UDP checksum over the IPv4 pseudo-header + UDP header + payload (RFC 768).
  {
    const std::uint8_t pseudo[12] = {
        static_cast<std::uint8_t>(src_ip >> 24), static_cast<std::uint8_t>(src_ip >> 16),
        static_cast<std::uint8_t>(src_ip >> 8),  static_cast<std::uint8_t>(src_ip),
        static_cast<std::uint8_t>(dst_ip >> 24), static_cast<std::uint8_t>(dst_ip >> 16),
        static_cast<std::uint8_t>(dst_ip >> 8),  static_cast<std::uint8_t>(dst_ip),
        0, kIpProtoUdp,
        static_cast<std::uint8_t>(udp_len >> 8), static_cast<std::uint8_t>(udp_len)};
    std::uint32_t sum = 0;
    for (std::size_t i = 0; i + 1 < sizeof(pseudo); i += 2)
      sum += static_cast<std::uint32_t>((pseudo[i] << 8) | pseudo[i + 1]);
    for (std::size_t i = 0; i + 1 < udp_len; i += 2)
      sum += static_cast<std::uint32_t>((udp[i] << 8) | udp[i + 1]);
    if (udp_len & 1) sum += static_cast<std::uint32_t>(udp[udp_len - 1] << 8);
    while (sum >> 16) sum = (sum & 0xffff) + (sum >> 16);
    std::uint16_t cksum = static_cast<std::uint16_t>(~sum);
    if (cksum == 0) cksum = 0xffff;      // 0 means "no checksum" for UDP
    write_u16_be(udp + 6, cksum);
  }
  return out;
}

// ---- Ethernet / IPv4 / TCP framing ----------------------------------------
//
// Used by the CTP replay tooling (apps/extract_ctp_frames.cpp reads a recorded
// OpenCTP pcap and reassembles the front->client TCP byte stream) and its host
// test. Kept here so the packet codec lives in one dependency-free header.

inline constexpr std::uint8_t kIpProtoTcp = 6;
inline constexpr std::size_t kTcpHeaderSize = 20;

struct TcpSegmentView {
  std::uint16_t src_port{0};
  std::uint16_t dst_port{0};
  std::uint32_t seq{0};
  std::uint32_t src_ip{0};
  std::uint32_t dst_ip{0};
  std::span<const std::uint8_t> payload{};
};

// Strip Ethernet + IPv4 + TCP headers; returns the TCP payload view plus the
// 5-tuple identifiers, or std::nullopt if truncated / not IPv4/TCP.
inline std::optional<TcpSegmentView> strip_l2_l3_tcp(std::span<const std::uint8_t> packet) {
  if (packet.size() < kEthHeaderSize + kIpv4HeaderSize + kTcpHeaderSize) return std::nullopt;
  if (read_u16_be(packet.data() + 12) != kEthertypeIpv4) return std::nullopt;
  const std::uint8_t* ip = packet.data() + kEthHeaderSize;
  if ((ip[0] >> 4) != 4) return std::nullopt;
  const std::uint8_t ihl = static_cast<std::uint8_t>((ip[0] & 0x0f) * 4);
  if (ihl < kIpv4HeaderSize) return std::nullopt;
  if (ip[9] != kIpProtoTcp) return std::nullopt;
  const std::uint16_t ip_total_len = read_u16_be(ip + 2);
  if (ip_total_len < ihl + kTcpHeaderSize) return std::nullopt;
  if (packet.size() < kEthHeaderSize + ip_total_len) return std::nullopt;
  const std::uint8_t* tcp = ip + ihl;
  const std::uint8_t data_offset = static_cast<std::uint8_t>((tcp[12] >> 4) * 4);
  if (data_offset < kTcpHeaderSize) return std::nullopt;
  const std::size_t l4_start = kEthHeaderSize + ihl;
  if (packet.size() < l4_start + data_offset) return std::nullopt;
  TcpSegmentView seg;
  seg.src_ip = read_u32_be(ip + 12);
  seg.dst_ip = read_u32_be(ip + 16);
  seg.src_port = read_u16_be(tcp + 0);
  seg.dst_port = read_u16_be(tcp + 2);
  seg.seq = read_u32_be(tcp + 4);
  const std::size_t ip_payload = ip_total_len - ihl;
  const std::size_t tcp_payload = ip_payload > data_offset ? ip_payload - data_offset : 0;
  if (packet.size() < l4_start + data_offset + tcp_payload) return std::nullopt;
  seg.payload = packet.subspan(l4_start + data_offset, tcp_payload);
  return seg;
}

// Build an Ethernet/IPv4/TCP frame carrying `tcp_payload`. Both checksums are
// computed so the frame survives L3-validating switches without --fixcsum.
inline std::vector<std::uint8_t> build_ethernet_ipv4_tcp(
    const std::array<std::uint8_t, 6>& dst_mac,
    const std::array<std::uint8_t, 6>& src_mac,
    std::uint32_t src_ip, std::uint32_t dst_ip,
    std::uint16_t src_port, std::uint16_t dst_port,
    std::uint32_t seq, std::span<const std::uint8_t> tcp_payload) {
  const std::size_t tcp_len = kTcpHeaderSize + tcp_payload.size();
  const std::size_t ip_len = kIpv4HeaderSize + tcp_len;
  const std::size_t total = kEthHeaderSize + ip_len;
  std::vector<std::uint8_t> out(total, 0);
  std::uint8_t* p = out.data();
  std::copy(dst_mac.begin(), dst_mac.end(), p);
  std::copy(src_mac.begin(), src_mac.end(), p + 6);
  write_u16_be(p + 12, kEthertypeIpv4);
  std::uint8_t* ip = p + kEthHeaderSize;
  ip[0] = 0x45;
  write_u16_be(ip + 2, static_cast<std::uint16_t>(ip_len));
  ip[8] = 64;
  ip[9] = kIpProtoTcp;
  write_u32_be(ip + 12, src_ip);
  write_u32_be(ip + 16, dst_ip);
  write_u16_be(ip + 10, internet_checksum(ip, kIpv4HeaderSize));
  std::uint8_t* tcp = ip + kIpv4HeaderSize;
  write_u16_be(tcp + 0, src_port);
  write_u16_be(tcp + 2, dst_port);
  write_u32_be(tcp + 4, seq);
  write_u32_be(tcp + 8, 0);
  tcp[12] = static_cast<std::uint8_t>(5 << 4);  // data offset = 5 (20 bytes), no flags
  write_u16_be(tcp + 14, 0xffff);               // window
  std::copy(tcp_payload.begin(), tcp_payload.end(), tcp + kTcpHeaderSize);
  // TCP checksum over the IPv4 pseudo-header + TCP header + payload (RFC 793).
  {
    const std::uint8_t pseudo[12] = {
        static_cast<std::uint8_t>(src_ip >> 24), static_cast<std::uint8_t>(src_ip >> 16),
        static_cast<std::uint8_t>(src_ip >> 8),  static_cast<std::uint8_t>(src_ip),
        static_cast<std::uint8_t>(dst_ip >> 24), static_cast<std::uint8_t>(dst_ip >> 16),
        static_cast<std::uint8_t>(dst_ip >> 8),  static_cast<std::uint8_t>(dst_ip),
        0, kIpProtoTcp,
        static_cast<std::uint8_t>(tcp_len >> 8), static_cast<std::uint8_t>(tcp_len)};
    std::uint32_t sum = 0;
    for (std::size_t i = 0; i + 1 < sizeof(pseudo); i += 2)
      sum += static_cast<std::uint32_t>((pseudo[i] << 8) | pseudo[i + 1]);
    for (std::size_t i = 0; i + 1 < tcp_len; i += 2)
      sum += static_cast<std::uint32_t>((tcp[i] << 8) | tcp[i + 1]);
    if (tcp_len & 1) sum += static_cast<std::uint32_t>(tcp[tcp_len - 1] << 8);
    while (sum >> 16) sum = (sum & 0xffff) + (sum >> 16);
    write_u16_be(tcp + 16, static_cast<std::uint16_t>(~sum));
  }
  return out;
}

// ---- pcap (classic, microsecond resolution) -------------------------------

inline constexpr std::uint32_t kPcapMagic = 0xa1b2c3d4;  // microsecond ts
inline constexpr std::uint32_t kPcapLinkEthernet = 1;
inline constexpr std::size_t kPcapGlobalHeaderSize = 24;
inline constexpr std::size_t kPcapRecordHeaderSize = 16;

struct PcapGlobalHeader {
  std::uint32_t magic{kPcapMagic};
  std::uint16_t version_major{2};
  std::uint16_t version_minor{4};
  std::int32_t thiszone{0};
  std::uint32_t sigfigs{0};
  std::uint32_t snaplen{65535};
  std::uint32_t network{kPcapLinkEthernet};
};

struct PcapRecordHeader {
  std::uint32_t ts_sec{0};
  std::uint32_t ts_usec{0};
  std::uint32_t incl_len{0};
  std::uint32_t orig_len{0};
};

inline void write_pcap_global_header(std::vector<std::uint8_t>& out) {
  const std::size_t pos = out.size();
  out.resize(pos + kPcapGlobalHeaderSize);
  std::uint8_t* p = out.data() + pos;
  // pcap magic 0xa1b2c3d4 written little-endian on disk (d4 c3 b2 a1). An LE
  // reader sees 0xa1b2c3d4 natively and does not swap; the rest of the header
  // and all record fields are therefore little-endian too.
  p[0] = 0xd4;
  p[1] = 0xc3;
  p[2] = 0xb2;
  p[3] = 0xa1;
  auto put32 = [&](std::size_t off, std::uint32_t v) {
    p[off] = static_cast<std::uint8_t>(v & 0xff);
    p[off + 1] = static_cast<std::uint8_t>((v >> 8) & 0xff);
    p[off + 2] = static_cast<std::uint8_t>((v >> 16) & 0xff);
    p[off + 3] = static_cast<std::uint8_t>((v >> 24) & 0xff);
  };
  auto put16 = [&](std::size_t off, std::uint16_t v) {
    p[off] = static_cast<std::uint8_t>(v & 0xff);
    p[off + 1] = static_cast<std::uint8_t>((v >> 8) & 0xff);
  };
  put16(4, 2);
  put16(6, 4);
  put32(8, 0);
  put32(12, 0);
  put32(16, 65535);
  put32(20, kPcapLinkEthernet);
}

inline void write_pcap_record(std::vector<std::uint8_t>& out, std::uint32_t ts_sec,
                              std::uint32_t ts_usec, std::span<const std::uint8_t> data) {
  const std::size_t pos = out.size();
  out.resize(pos + kPcapRecordHeaderSize + data.size());
  std::uint8_t* p = out.data() + pos;
  auto put32 = [&](std::size_t off, std::uint32_t v) {
    p[off] = static_cast<std::uint8_t>(v & 0xff);
    p[off + 1] = static_cast<std::uint8_t>((v >> 8) & 0xff);
    p[off + 2] = static_cast<std::uint8_t>((v >> 16) & 0xff);
    p[off + 3] = static_cast<std::uint8_t>((v >> 24) & 0xff);
  };
  put32(0, ts_sec);
  put32(4, ts_usec);
  put32(8, static_cast<std::uint32_t>(data.size()));
  put32(12, static_cast<std::uint32_t>(data.size()));
  std::copy(data.begin(), data.end(), p + kPcapRecordHeaderSize);
}

// Read a pcap record header from a byte span at `offset` (little-endian,
// matching write_pcap_global_header). Returns nullopt on truncation.
inline std::optional<std::pair<PcapRecordHeader, std::size_t>> read_pcap_record(
    std::span<const std::uint8_t> buffer, std::size_t offset) {
  if (offset + kPcapRecordHeaderSize > buffer.size()) return std::nullopt;
  const std::uint8_t* p = buffer.data() + offset;
  auto get32 = [&](std::size_t off) {
    return static_cast<std::uint32_t>(p[off]) |
           (static_cast<std::uint32_t>(p[off + 1]) << 8) |
           (static_cast<std::uint32_t>(p[off + 2]) << 16) |
           (static_cast<std::uint32_t>(p[off + 3]) << 24);
  };
  PcapRecordHeader h;
  h.ts_sec = get32(0);
  h.ts_usec = get32(4);
  h.incl_len = get32(8);
  h.orig_len = get32(12);
  return std::make_pair(h, offset + kPcapRecordHeaderSize);
}

}  // namespace md::moldudp
