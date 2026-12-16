#pragma once

// Reassemble an ordered TCP byte stream from a classic pcap capture. Used by
// apps/extract_ctp_frames.cpp to turn a recorded OpenCTP session into the raw
// front->client FTD byte stream that apps/ctp_replay_bridge.cpp plays back to a
// CTP SDK instance. Pure (no sockets), so it is unit-tested on this machine
// with a synthetic pcap built by tests/ctp_replay_tests.cpp.

#include <market/dpdk/moldudp_codec.h>

#include <algorithm>
#include <cstdint>
#include <span>
#include <vector>

namespace md::ctp_replay {

enum class Direction {
  FrontToClient,  // src == (front_ip, front_port): the market data the SDK reads
  ClientToFront,  // dst == (front_ip, front_port): login requests etc.
};

struct ReassembleStats {
  std::uint64_t packets_total{0};
  std::uint64_t tcp_packets{0};
  std::uint64_t matching_packets{0};
  std::uint64_t segments_with_payload{0};
  std::uint64_t bytes_out{0};
  std::uint64_t duplicate_bytes{0};
  std::uint64_t gaps{0};
  std::uint64_t gap_bytes{0};
};

namespace detail {
struct Segment {
  std::uint32_t seq{0};
  std::vector<std::uint8_t> payload;
};
}  // namespace detail

inline std::vector<std::uint8_t> reassemble_tcp_stream(
    std::span<const std::uint8_t> pcap_bytes, std::uint32_t front_ip,
    std::uint16_t front_port, Direction direction, ReassembleStats& stats) {
  if (pcap_bytes.size() < md::moldudp::kPcapGlobalHeaderSize) return {};
  // Magic is written little-endian on disk (d4 c3 b2 a1).
  if (!(pcap_bytes[0] == 0xd4 && pcap_bytes[1] == 0xc3 && pcap_bytes[2] == 0xb2 &&
        pcap_bytes[3] == 0xa1)) {
    return {};
  }

  std::vector<detail::Segment> segments;
  std::size_t offset = md::moldudp::kPcapGlobalHeaderSize;
  while (true) {
    auto rec = md::moldudp::read_pcap_record(pcap_bytes, offset);
    if (!rec) break;
    const auto& hdr = rec->first;
    offset = rec->second;
    ++stats.packets_total;
    if (offset + hdr.incl_len > pcap_bytes.size()) break;
    const auto packet = pcap_bytes.subspan(offset, hdr.incl_len);
    offset += hdr.incl_len;
    const auto seg = md::moldudp::strip_l2_l3_tcp(packet);
    if (!seg) continue;
    ++stats.tcp_packets;
    const bool front_to_client = (seg->src_ip == front_ip && seg->src_port == front_port);
    const bool client_to_front = (seg->dst_ip == front_ip && seg->dst_port == front_port);
    const bool matches =
        direction == Direction::FrontToClient ? front_to_client : client_to_front;
    if (!matches) continue;
    ++stats.matching_packets;
    if (seg->payload.empty()) continue;
    ++stats.segments_with_payload;
    detail::Segment s;
    s.seq = seg->seq;
    s.payload.assign(seg->payload.begin(), seg->payload.end());
    segments.push_back(std::move(s));
  }

  // Sort by sequence and merge overlaps (handles reordering, retransmits, and
  // zero-window splits). Sequence wraparound is ignored — a market-data capture
  // that crosses 4 GiB of payload is not a realistic bench input.
  std::sort(segments.begin(), segments.end(),
            [](const detail::Segment& a, const detail::Segment& b) { return a.seq < b.seq; });

  std::vector<std::uint8_t> out;
  bool have_base = false;
  std::uint32_t next_seq = 0;
  for (const auto& seg : segments) {
    const std::uint32_t seg_end = seg.seq + static_cast<std::uint32_t>(seg.payload.size());
    if (!have_base) {
      next_seq = seg.seq;
      have_base = true;
    }
    if (seg_end <= next_seq) {
      stats.duplicate_bytes += seg.payload.size();
      continue;  // fully covered by earlier data
    }
    if (seg.seq > next_seq) {
      stats.gaps += 1;
      stats.gap_bytes += static_cast<std::uint64_t>(seg.seq - next_seq);
      // Missing bytes cannot be recovered; skip the hole and keep the stream
      // contiguous from this segment onward (a clean capture has no gaps).
      next_seq = seg.seq;
    }
    const std::uint32_t skip = next_seq - seg.seq;  // overlap prefix already covered
    const auto* start = seg.payload.data() + skip;
    const std::size_t n = seg.payload.size() - static_cast<std::size_t>(skip);
    out.insert(out.end(), start, start + n);
    stats.duplicate_bytes += skip;
    next_seq = seg_end;
  }
  stats.bytes_out = out.size();
  return out;
}

}  // namespace md::ctp_replay
