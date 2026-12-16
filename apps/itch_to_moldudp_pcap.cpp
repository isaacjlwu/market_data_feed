// Convert a raw NASDAQ ITCH 5.0 binary file (length-prefixed message stream)
// into a pcap of MoldUDP64-over-UDP packets, suitable for replay with MoonGen.
//
// Raw ITCH file record layout: [2-byte big-endian length][message body].
// MoldUDP64 payload layout:   [Session 10B][Seq 8B BE][Count 2B BE]
//                              { [MsgLen 2B BE][Msg body] } * Count
//
// Usage:
//   itch_to_moldudp_pcap --in <ITCH.bin> --out <out.pcap> [--limit N] [--mtu 1400]
//                        [--session MD] [--src-ip A.B.C.D] [--dst-ip ...]
//                        [--src-port 1234] [--dst-port 5678]
//                        [--src-mac 00:11:22:33:44:55] [--dst-mac 66:77:88:99:aa:bb]
//   itch_to_moldudp_pcap --verify --in <ITCH.bin> --pcap <out.pcap> [--limit N]
//
// Streaming: records are read and packed incrementally, so an 8 GB source file
// does not need to fit in memory. Exits 0 on success and prints a JSON summary.

#include <market/dpdk/itch_file.h>
#include <market/dpdk/moldudp_codec.h>

#include <array>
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

// ---- CLI helpers ----------------------------------------------------------

std::string_view flag_value(int argc, char** argv, std::string_view key,
                            std::string_view def = {}) {
  const std::string eq = std::string("--") + std::string(key) + "=";
  const std::string bare = std::string("--") + std::string(key);
  for (int i = 1; i < argc; ++i) {
    std::string_view a = argv[i];
    if (a.rfind(eq, 0) == 0) return a.substr(eq.size());
    if (a == bare) {
      if (i + 1 < argc) return argv[i + 1];  // --key value (space separated)
      return "";
    }
  }
  return def;
}

bool has_flag(int argc, char** argv, std::string_view key) {
  for (int i = 1; i < argc; ++i) {
    std::string_view a = argv[i];
    if (a == "--" + std::string(key) || a.rfind(std::string("--") + std::string(key) + "=", 0) == 0)
      return true;
  }
  return false;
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
  if (part != 3) return 0;
  return out;
}

std::array<std::uint8_t, 6> parse_mac(std::string_view s) {
  std::array<std::uint8_t, 6> out{};
  std::size_t idx = 0;
  std::uint32_t acc = 0;
  bool have = false;
  for (char c : s) {
    if (c == ':') {
      if (idx < out.size()) out[idx++] = static_cast<std::uint8_t>(acc & 0xff);
      acc = 0;
      have = false;
    } else {
      int v = 0;
      if (c >= '0' && c <= '9') v = c - '0';
      else if (c >= 'a' && c <= 'f') v = c - 'a' + 10;
      else if (c >= 'A' && c <= 'F') v = c - 'A' + 10;
      else continue;
      acc = acc * 16 + static_cast<std::uint32_t>(v);
      have = true;
    }
  }
  if (have && idx < out.size()) out[idx++] = static_cast<std::uint8_t>(acc & 0xff);
  return out;
}

std::uint64_t fnv_update(std::uint64_t h, const std::vector<std::uint8_t>& data) {
  for (std::uint8_t b : data) {
    h ^= b;
    h *= 1099511628211ULL;
  }
  return h;
}

struct PackOptions {
  std::string session = "MD";
  std::uint32_t src_ip = 0x0a000001;       // 10.0.0.1
  std::uint32_t dst_ip = 0x0a000002;       // 10.0.0.2
  std::uint16_t src_port = 5000;
  std::uint16_t dst_port = 6000;
  std::array<std::uint8_t, 6> src_mac{0x00, 0x11, 0x22, 0x33, 0x44, 0x55};
  std::array<std::uint8_t, 6> dst_mac{0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb};
  std::size_t mtu = 1400;                  // max MoldUDP64 payload bytes/packet
};

struct PackStats {
  std::uint64_t messages = 0;
  std::uint64_t packets = 0;
  std::uint64_t bytes = 0;
  std::uint64_t bad_length = 0;
  bool truncated_tail = false;
};

void write_pcap_global_to(std::ostream& out) {
  std::vector<std::uint8_t> buf;
  md::moldudp::write_pcap_global_header(buf);
  out.write(reinterpret_cast<const char*>(buf.data()),
            static_cast<std::streamsize>(buf.size()));
}

void write_pcap_record_to(std::ostream& out, std::span<const std::uint8_t> frame) {
  std::vector<std::uint8_t> buf;
  md::moldudp::write_pcap_record(buf, 0, 0, frame);
  out.write(reinterpret_cast<const char*>(buf.data()),
            static_cast<std::streamsize>(buf.size()));
}

// Stream records -> MoldUDP64 packets -> Ethernet/IPv4/UDP frames -> pcap.
bool stream_convert(std::istream& in, std::ostream& out, const PackOptions& opt,
                    std::uint64_t limit, PackStats& stats) {
  write_pcap_global_to(out);
  md::dpdk::ItchRecordReader reader(in);

  std::vector<std::vector<std::uint8_t>> current;
  std::size_t current_payload = md::moldudp::kMoldudpHeaderSize;
  std::uint64_t next_seq = 1;
  auto flush = [&]() {
    if (current.empty()) return;
    std::vector<std::span<const std::uint8_t>> spans;
    spans.reserve(current.size());
    for (auto& b : current) spans.push_back(b);
    auto payload = md::moldudp::build_moldudp(opt.session, next_seq, spans);
    auto frame = md::moldudp::build_ethernet_ipv4_udp(
        opt.dst_mac, opt.src_mac, opt.src_ip, opt.dst_ip, opt.src_port, opt.dst_port, payload);
    write_pcap_record_to(out, frame);
    next_seq += current.size();
    ++stats.packets;
    stats.bytes += frame.size();
    current.clear();
    current_payload = md::moldudp::kMoldudpHeaderSize;
  };

  std::vector<std::uint8_t> body;
  bool truncated = false;
  while (reader.next(body, /*validate=*/true, truncated, stats.bad_length)) {
    const std::size_t add = md::moldudp::kMoldudpMsgLenSize + body.size();
    if (!current.empty() && current_payload + add > opt.mtu) flush();
    current.push_back(std::move(body));
    current_payload += add;
    ++stats.messages;
    if (current_payload >= opt.mtu) flush();
    if (limit != 0 && stats.messages >= limit) break;
  }
  flush();
  stats.truncated_tail = truncated;
  return true;
}

// ---- verify ---------------------------------------------------------------

bool read_pcap_bodies(std::istream& in, std::vector<std::vector<std::uint8_t>>& bodies,
                      std::uint64_t limit) {
  bodies.clear();
  std::vector<std::uint8_t> file((std::istreambuf_iterator<char>(in)),
                                 std::istreambuf_iterator<char>());
  if (file.size() < md::moldudp::kPcapGlobalHeaderSize) return false;
  if (!(file[0] == 0xd4 && file[1] == 0xc3 && file[2] == 0xb2 && file[3] == 0xa1)) return false;
  std::size_t off = md::moldudp::kPcapGlobalHeaderSize;
  std::uint64_t produced = 0;
  while (true) {
    auto rec = md::moldudp::read_pcap_record(file, off);
    if (!rec) break;
    const auto& hdr = rec->first;
    off = rec->second;
    if (off + hdr.incl_len > file.size()) return false;
    std::span<const std::uint8_t> packet(file.data() + off, hdr.incl_len);
    off += hdr.incl_len;
    auto udp = md::moldudp::strip_l2_l3_l4(packet);
    if (!udp) continue;
    md::moldudp::MoldudpHeader mh;
    std::vector<md::moldudp::MoldudpMsgView> msgs;
    const auto st = md::moldudp::parse_moldudp(*udp, mh, msgs);
    if (st != md::moldudp::MoldudpStatus::Ok) continue;
    for (const auto& m : msgs) {
      bodies.emplace_back(m.body.begin(), m.body.end());
      ++produced;
      if (limit != 0 && produced >= limit) return true;
    }
  }
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  const bool verify = has_flag(argc, argv, "verify");
  const std::string in_path(flag_value(argc, argv, "in"));
  if (in_path.empty()) {
    std::cerr << "error: --in <ITCH file> is required\n";
    return 2;
  }
  const std::uint64_t limit = [&] {
    auto s = flag_value(argc, argv, "limit");
    return s.empty() ? 0 : std::strtoull(std::string(s).c_str(), nullptr, 10);
  }();

  if (verify) {
    const std::string pcap_path(flag_value(argc, argv, "pcap"));
    if (pcap_path.empty()) {
      std::cerr << "error: --verify requires --pcap <file>\n";
      return 2;
    }
    std::ifstream src(in_path, std::ios::binary);
    if (!src) { std::cerr << "error: cannot open source " << in_path << "\n"; return 1; }
    std::ifstream pcap(pcap_path, std::ios::binary);
    if (!pcap) { std::cerr << "error: cannot open pcap " << pcap_path << "\n"; return 1; }

    // Hash source bodies (streaming) and pcap bodies (materialized; small for
    // --limit), then compare count + hash.
    md::dpdk::ItchRecordReader reader(src);
    std::vector<std::uint8_t> body;
    bool truncated = false;
    std::uint64_t src_bad = 0;
    std::uint64_t src_count = 0;
    std::uint64_t src_hash = 14695981039346656037ULL;
    while (reader.next(body, /*validate=*/true, truncated, src_bad)) {
      src_hash = fnv_update(src_hash, body);
      ++src_count;
      if (limit != 0 && src_count >= limit) break;
    }

    std::vector<std::vector<std::uint8_t>> pcap_bodies;
    if (!read_pcap_bodies(pcap, pcap_bodies, limit)) {
      std::cerr << "error: failed to parse pcap\n";
      return 1;
    }
    std::uint64_t pcap_hash = 14695981039346656037ULL;
    for (const auto& b : pcap_bodies) pcap_hash = fnv_update(pcap_hash, b);

    const bool ok = (src_count == pcap_bodies.size()) && (src_hash == pcap_hash);
    std::printf("{\"verify\":%s,\"source_messages\":%llu,\"pcap_messages\":%llu,"
                "\"bad_length\":%llu}\n",
                ok ? "true" : "false", static_cast<unsigned long long>(src_count),
                static_cast<unsigned long long>(pcap_bodies.size()),
                static_cast<unsigned long long>(src_bad));
    return ok ? 0 : 1;
  }

  // Convert mode.
  const std::string out_path(flag_value(argc, argv, "out"));
  if (out_path.empty()) {
    std::cerr << "error: --out <pcap> is required (or use --verify)\n";
    return 2;
  }
  PackOptions opt;
  auto s = flag_value(argc, argv, "session");
  if (!s.empty()) opt.session = std::string(s);
  s = flag_value(argc, argv, "src-ip");
  if (!s.empty()) opt.src_ip = parse_ipv4(s);
  s = flag_value(argc, argv, "dst-ip");
  if (!s.empty()) opt.dst_ip = parse_ipv4(s);
  s = flag_value(argc, argv, "src-port");
  if (!s.empty()) opt.src_port = static_cast<std::uint16_t>(std::stoul(std::string(s)));
  s = flag_value(argc, argv, "dst-port");
  if (!s.empty()) opt.dst_port = static_cast<std::uint16_t>(std::stoul(std::string(s)));
  s = flag_value(argc, argv, "src-mac");
  if (!s.empty()) opt.src_mac = parse_mac(s);
  s = flag_value(argc, argv, "dst-mac");
  if (!s.empty()) opt.dst_mac = parse_mac(s);
  s = flag_value(argc, argv, "mtu");
  if (!s.empty()) opt.mtu = static_cast<std::size_t>(std::stoul(std::string(s)));

  std::ifstream src(in_path, std::ios::binary);
  if (!src) { std::cerr << "error: cannot open " << in_path << "\n"; return 1; }
  std::ofstream out(out_path, std::ios::binary);
  if (!out) { std::cerr << "error: cannot write " << out_path << "\n"; return 1; }
  PackStats stats;
  stream_convert(src, out, opt, limit, stats);
  out.close();
  std::printf("{\"messages\":%llu,\"packets\":%llu,\"bytes\":%llu,\"bad_length\":%llu,"
              "\"truncated_tail\":%s,\"out\":\"%s\"}\n",
              static_cast<unsigned long long>(stats.messages),
              static_cast<unsigned long long>(stats.packets),
              static_cast<unsigned long long>(stats.bytes),
              static_cast<unsigned long long>(stats.bad_length),
              stats.truncated_tail ? "true" : "false", out_path.c_str());
  return 0;
}
