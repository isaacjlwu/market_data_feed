// Correctness test for the DPDK receiver's decode path, runnable on a machine
// without DPDK hardware. It feeds real ITCH data through two code paths and
// demands byte-identical MarketEvents:
//   A) direct  : raw length-prefixed stream  -> ItchParser
//   B) dpdk    : same records -> MoldUDP64 packets -> MoldudpItchDecoder
// Path B is exactly what apps/dpdk_md_feed.cpp executes per received UDP
// datagram, so this proves the receiver's protocol decode is correct before
// any DPDK hardware is involved.

#include <market/dpdk/dpdk_md_pipeline.h>
#include <market/dpdk/itch_file.h>
#include <market/dpdk/moldudp_codec.h>
#include <market/ingest/itch.h>
#include <market/live/protocol.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

#define CHECK(expression) do { if (!(expression)) throw std::runtime_error(#expression); } while (false)

const char* find_itch_sample() {
  if (const char* e = std::getenv("MD_ITCH_SAMPLE")) return e;
  if (const char* e = std::getenv("ITCH_SAMPLE")) return e;
  static const char* kKnown =
      "/media/isaac/DATA/quant/study/kungfu/quant-resume-prep/lib/12302019.NASDAQ_ITCH50";
  if (std::filesystem::exists(kKnown)) return kKnown;
  return nullptr;
}

void test_decode_path_matches_direct_parse(const char* sample, std::uint64_t limit) {
  std::ifstream in(sample, std::ios::binary);
  CHECK(in);
  md::dpdk::ItchRecordReader reader(in);

  std::vector<std::vector<std::uint8_t>> bodies;
  bodies.reserve(limit);
  std::vector<std::uint8_t> body;
  bool truncated = false;
  std::uint64_t bad = 0;
  while (reader.next(body, true, truncated, bad) && bodies.size() < limit) {
    bodies.push_back(body);
  }
  CHECK(!bodies.empty());

  // Path A: direct parse of the reconstructed length-prefixed stream.
  std::vector<md::MarketEvent> direct;
  md::ItchParser direct_parser({}, [&](const md::MarketEvent& e) { direct.push_back(e); }, {});
  std::vector<std::uint8_t> raw;
  raw.reserve(bodies.size() * 20);
  std::uint8_t lenbuf[2];
  for (const auto& b : bodies) {
    md::moldudp::write_u16_be(lenbuf, static_cast<std::uint16_t>(b.size()));
    raw.insert(raw.end(), lenbuf, lenbuf + 2);
    raw.insert(raw.end(), b.begin(), b.end());
  }
  direct_parser.feed(raw.data(), raw.size());
  direct_parser.finish();

  // Path B: pack into MoldUDP64 packets (mtu-bounded, as the converter does),
  // then decode each packet's UDP payload through the DPDK pipeline decoder.
  std::vector<md::MarketEvent> via_dpdk;
  md::dpdk::MoldudpItchDecoder decoder([&](const md::MarketEvent& e) { via_dpdk.push_back(e); });
  constexpr std::size_t kMtu = 1400;
  std::vector<std::span<const std::uint8_t>> current;
  std::size_t current_payload = md::moldudp::kMoldudpHeaderSize;
  std::uint64_t next_seq = 1;
  auto flush = [&]() {
    if (current.empty()) return;
    auto payload = md::moldudp::build_moldudp("MD", next_seq, current);
    next_seq += current.size();
    decoder.decode(payload);
    current.clear();
    current_payload = md::moldudp::kMoldudpHeaderSize;
  };
  for (const auto& b : bodies) {
    const std::size_t add = md::moldudp::kMoldudpMsgLenSize + b.size();
    if (!current.empty() && current_payload + add > kMtu) flush();
    current.push_back(b);
    current_payload += add;
    if (current_payload >= kMtu) flush();
  }
  flush();

  CHECK(direct.size() == via_dpdk.size());
  for (std::size_t i = 0; i < direct.size(); ++i) {
    CHECK(std::memcmp(&direct[i], &via_dpdk[i], sizeof(md::MarketEvent)) == 0);
  }
  // Decoder ITCH stats must match the direct parser's.
  CHECK(decoder.itch_stats().records == direct_parser.stats().records);
  CHECK(decoder.itch_stats().length_errors == direct_parser.stats().length_errors);
  std::printf("[dpdk_decode] matched %zu MarketEvents across %zu source records (bad_length=%llu)\n",
              direct.size(), bodies.size(), static_cast<unsigned long long>(bad));
}

void test_to_normalized_stamps_wire_arrival() {
  md::MarketEvent e;
  e.instrument_id = 42;
  e.price_scale = 10000;
  e.bid_prices[0] = 1234567;
  e.ask_prices[0] = 1234568;
  e.trade_price = 1234567;
  e.exchange_time_ns = 999;
  constexpr std::int64_t kWireNs = 123456789000LL;
  auto t = md::dpdk::to_normalized(e, 7, 3, 555, kWireNs, live::ArrivalMode::DpdkHardware);
  CHECK(t.tick_id == 7);
  CHECK(t.instrument_sequence == 3);
  CHECK(t.callback_mono_ns == 555);
  CHECK(t.wire_arrival_mono_ns == kWireNs);
  CHECK(t.arrival_mode == static_cast<std::uint8_t>(live::ArrivalMode::DpdkHardware));
  CHECK(t.bid_price == 1234567.0 / 10000.0);

  auto t2 = md::dpdk::to_normalized(e, 1, 1, 0, 0, live::ArrivalMode::SdkKernel);
  CHECK(t2.arrival_mode == static_cast<std::uint8_t>(live::ArrivalMode::SdkKernel));
  CHECK(t2.wire_arrival_mono_ns == 0);
}

}  // namespace

int main() {
  try {
    test_to_normalized_stamps_wire_arrival();
    const char* sample = find_itch_sample();
    if (sample == nullptr) {
      std::cout << "dpdk_decode_tests: SKIP (no ITCH sample; set MD_ITCH_SAMPLE)\n";
      return 0;
    }
    test_decode_path_matches_direct_parse(sample, /*limit=*/100000);
    std::cout << "dpdk_decode_tests: PASS\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "dpdk_decode_tests: FAIL: " << error.what() << '\n';
    return 1;
  }
}
