// Unit tests for the MoldUDP64 / Ethernet-IPv4-UDP / pcap codec used by both
// the ITCH->pcap converter and the DPDK receiver. Pure code: no DPDK hardware
// required, so these run on this machine.

#include "market/dpdk/moldudp_codec.h"

#include <cstdint>
#include <cstdio>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

#define CHECK(expression) do { if (!(expression)) throw std::runtime_error(#expression); } while (false)

using md::moldudp::MoldudpHeader;
using md::moldudp::MoldudpMsgView;
using md::moldudp::MoldudpStatus;

std::vector<std::uint8_t> body(std::initializer_list<std::uint8_t> b) {
  return std::vector<std::uint8_t>(b);
}

std::vector<std::uint8_t> seq_body(std::uint8_t seed, std::size_t n) {
  std::vector<std::uint8_t> v(n);
  for (std::size_t i = 0; i < n; ++i) v[i] = static_cast<std::uint8_t>(seed + i);
  return v;
}

void test_moldudp_roundtrip() {
  std::vector<std::vector<std::uint8_t>> bodies = {seq_body(1, 5), seq_body(10, 3), seq_body(20, 8)};
  std::vector<std::span<const std::uint8_t>> spans;
  for (auto& b : bodies) spans.push_back(b);
  auto payload = md::moldudp::build_moldudp("MD", 100, spans);

  MoldudpHeader h;
  std::vector<MoldudpMsgView> msgs;
  CHECK(md::moldudp::parse_moldudp(payload, h, msgs) == MoldudpStatus::Ok);
  CHECK(h.message_count == 3);
  CHECK(h.sequence == 100);
  CHECK(msgs.size() == 3);
  CHECK(msgs[0].sequence == 100);
  CHECK(msgs[1].sequence == 101);
  CHECK(msgs[2].sequence == 102);
  for (std::size_t i = 0; i < bodies.size(); ++i) {
    CHECK(msgs[i].body.size() == bodies[i].size());
    CHECK(std::equal(msgs[i].body.begin(), msgs[i].body.end(), bodies[i].begin()));
  }
}

void test_truncation() {
  // Header truncated.
  std::vector<std::uint8_t> short_header(10, 0);
  MoldudpHeader h;
  std::vector<MoldudpMsgView> msgs;
  CHECK(md::moldudp::parse_moldudp(short_header, h, msgs) == MoldudpStatus::TruncatedHeader);

  // Header claims 1 message but length prefix is truncated.
  std::vector<std::uint8_t> bad(md::moldudp::kMoldudpHeaderSize + 1, 0);
  md::moldudp::write_u16_be(bad.data() + 18, 1);  // count = 1
  CHECK(md::moldudp::parse_moldudp(bad, h, msgs) == MoldudpStatus::TruncatedMessage);

  // Length prefix present (says 5) but body truncated.
  std::vector<std::uint8_t> bad2(md::moldudp::kMoldudpHeaderSize + 2 + 3, 0);
  md::moldudp::write_u16_be(bad2.data() + 18, 1);
  md::moldudp::write_u16_be(bad2.data() + md::moldudp::kMoldudpHeaderSize, 5);
  CHECK(md::moldudp::parse_moldudp(bad2, h, msgs) == MoldudpStatus::TruncatedMessage);

  // Empty payload is valid (zero-count heartbeat) only if >= header size.
  std::vector<std::uint8_t> empty(md::moldudp::kMoldudpHeaderSize, 0);
  CHECK(md::moldudp::parse_moldudp(empty, h, msgs) == MoldudpStatus::Ok);
  CHECK(h.message_count == 0);
  CHECK(msgs.empty());
}

void test_full_packet_roundtrip() {
  std::vector<std::vector<std::uint8_t>> bodies = {seq_body(1, 20), seq_body(50, 7)};
  std::vector<std::span<const std::uint8_t>> spans;
  for (auto& b : bodies) spans.push_back(b);
  auto payload = md::moldudp::build_moldudp("FEED", 7, spans);

  std::array<std::uint8_t, 6> smac{0, 1, 2, 3, 4, 5};
  std::array<std::uint8_t, 6> dmac{6, 7, 8, 9, 10, 11};
  auto frame = md::moldudp::build_ethernet_ipv4_udp(dmac, smac, 0x0a000001, 0x0a000002,
                                                    4000, 5000, payload);
  CHECK(frame.size() == md::moldudp::kEthHeaderSize + md::moldudp::kIpv4HeaderSize +
                              md::moldudp::kUdpHeaderSize + payload.size());

  auto udp = md::moldudp::strip_l2_l3_l4(frame);
  CHECK(udp.has_value());
  CHECK(udp->size() == payload.size());
  CHECK(std::equal(udp->begin(), udp->end(), payload.begin()));

  MoldudpHeader h;
  std::vector<MoldudpMsgView> msgs;
  CHECK(md::moldudp::parse_moldudp(*udp, h, msgs) == MoldudpStatus::Ok);
  CHECK(msgs.size() == 2);
}

void test_strip_bad_frames() {
  // Too short.
  std::vector<std::uint8_t> tiny(10, 0);
  CHECK(!md::moldudp::strip_l2_l3_l4(tiny).has_value());

  // Wrong ethertype.
  std::array<std::uint8_t, 6> mac{0};
  std::vector<std::uint8_t> frame(md::moldudp::kEthHeaderSize + md::moldudp::kIpv4HeaderSize +
                                       md::moldudp::kUdpHeaderSize + 4,
                                   0);
  md::moldudp::write_u16_be(frame.data() + 12, 0x0806);  // ARP, not IPv4
  CHECK(!md::moldudp::strip_l2_l3_l4(frame).has_value());

  // IPv4 but protocol = TCP (6), not UDP.
  md::moldudp::write_u16_be(frame.data() + 12, md::moldudp::kEthertypeIpv4);
  frame[md::moldudp::kEthHeaderSize + 9] = 6;
  CHECK(!md::moldudp::strip_l2_l3_l4(frame).has_value());
}

void test_pcap_record_roundtrip() {
  std::vector<std::uint8_t> file;
  md::moldudp::write_pcap_global_header(file);
  std::vector<std::uint8_t> data = {0xAA, 0xBB, 0xCC, 0xDD, 0xEE};
  md::moldudp::write_pcap_record(file, 123, 456, data);
  CHECK(file.size() == md::moldudp::kPcapGlobalHeaderSize + md::moldudp::kPcapRecordHeaderSize +
                            data.size());
  auto rec = md::moldudp::read_pcap_record(file, md::moldudp::kPcapGlobalHeaderSize);
  CHECK(rec.has_value());
  CHECK(rec->first.ts_sec == 123);
  CHECK(rec->first.ts_usec == 456);
  CHECK(rec->first.incl_len == data.size());
  const std::size_t body_off = rec->second;
  CHECK(std::equal(file.begin() + static_cast<std::ptrdiff_t>(body_off),
                   file.begin() + static_cast<std::ptrdiff_t>(body_off + data.size()),
                   data.begin()));
  CHECK(!md::moldudp::read_pcap_record(file, file.size()).has_value());  // EOF
}

// Verify MTU-bounded packing: many small bodies must split across multiple
// MoldUDP64 packets while preserving every message and monotonic sequence.
void test_packing_mtu() {
  constexpr std::size_t kMtu = 80;
  std::vector<std::vector<std::uint8_t>> bodies;
  for (int i = 0; i < 50; ++i) bodies.push_back(seq_body(static_cast<std::uint8_t>(i), 10));

  std::vector<std::span<const std::uint8_t>> current;
  std::size_t current_payload = md::moldudp::kMoldudpHeaderSize;
  std::uint64_t next_seq = 1;
  std::vector<std::vector<std::uint8_t>> all_decoded;
  std::size_t packets = 0;
  auto flush = [&]() {
    if (current.empty()) return;
    auto payload = md::moldudp::build_moldudp("MD", next_seq, current);
    MoldudpHeader h;
    std::vector<MoldudpMsgView> msgs;
    CHECK(md::moldudp::parse_moldudp(payload, h, msgs) == MoldudpStatus::Ok);
    CHECK(h.sequence == next_seq);
    for (auto& m : msgs) all_decoded.emplace_back(m.body.begin(), m.body.end());
    next_seq += current.size();
    current.clear();
    current_payload = md::moldudp::kMoldudpHeaderSize;
    ++packets;
  };
  for (auto& b : bodies) {
    const std::size_t add = md::moldudp::kMoldudpMsgLenSize + b.size();
    if (!current.empty() && current_payload + add > kMtu) flush();
    current.push_back(b);
    current_payload += add;
    if (current_payload >= kMtu) flush();
  }
  flush();

  CHECK(packets > 1);                 // actually split
  CHECK(all_decoded.size() == bodies.size());
  for (std::size_t i = 0; i < bodies.size(); ++i) {
    CHECK(all_decoded[i] == bodies[i]);
  }
}

}  // namespace

int main() {
  try {
    test_moldudp_roundtrip();
    test_truncation();
    test_full_packet_roundtrip();
    test_strip_bad_frames();
    test_pcap_record_roundtrip();
    test_packing_mtu();
    std::cout << "moldudp_tests: PASS\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "moldudp_tests: FAIL: " << error.what() << '\n';
    return 1;
  }
}
