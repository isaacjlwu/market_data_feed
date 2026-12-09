#include "market/ingest/custom_protocol.h"
#include "market/ingest/custom_tcp.h"
#include "market/spsc_queue.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

class TestFailure : public std::runtime_error {
 public:
  explicit TestFailure(const std::string& message) : std::runtime_error(message) {}
};

#define CHECK(condition)                                                                            \
  do {                                                                                              \
    if (!(condition)) {                                                                             \
      throw TestFailure(std::string(__FILE__) + ":" + std::to_string(__LINE__) +                   \
                        ": CHECK failed: " #condition);                                             \
    }                                                                                               \
  } while (false)

md::MarketEvent make_trade(std::int64_t price = 123450) {
  md::MarketEvent event;
  event.instrument_id = 600000;
  event.price_scale = 10000;
  event.quantity_scale = 100;
  event.side = md::Side::Buy;
  event.trade_price = price;
  event.trade_quantity = 3200;
  event.order_reference = 998877;
  event.bid_order_reference = 111;
  event.ask_order_reference = 222;
  event.exchange_time_ns = 1700000000123456789LL;
  event.send_mono_ns = 456789;
  return event;
}

md::MarketEvent make_snapshot() {
  md::MarketEvent event;
  event.instrument_id = 7;
  event.price_scale = 1000;
  event.quantity_scale = 1;
  event.exchange_time_ns = 123456789;
  event.send_mono_ns = 987654;
  for (std::size_t i = 0; i < md::custom::kSnapshotLevels; ++i) {
    event.bid_prices[i] = static_cast<std::int64_t>(10000 - i);
    event.ask_prices[i] = static_cast<std::int64_t>(10100 + i);
    event.bid_quantities[i] = static_cast<std::int64_t>(100 + i);
    event.ask_quantities[i] = static_cast<std::int64_t>(200 + i);
  }
  return event;
}

void append(std::vector<std::uint8_t>& destination, const std::vector<std::uint8_t>& source) {
  destination.insert(destination.end(), source.begin(), source.end());
}

void rewrite_crc(std::vector<std::uint8_t>& frame) {
  const std::uint32_t crc = md::custom::crc32(frame.data(), frame.size() - 4);
  for (int i = 0; i < 4; ++i) {
    frame[frame.size() - 4 + static_cast<std::size_t>(i)] =
        static_cast<std::uint8_t>(crc >> (24 - i * 8));
  }
}

void test_spsc_basics() {
  using md::SpscQueue;
  static_assert(alignof(SpscQueue<std::uint64_t>) >= 64);

  bool rejected = false;
  try {
    SpscQueue<int> invalid(3);
  } catch (const std::invalid_argument&) {
    rejected = true;
  }
  CHECK(rejected);
  rejected = false;
  try {
    SpscQueue<int> invalid(0);
  } catch (const std::invalid_argument&) {
    rejected = true;
  }
  CHECK(rejected);

  SpscQueue<int> queue(8);
  CHECK(queue.capacity() == 8);
  CHECK(queue.empty());
  for (int i = 0; i < 8; ++i) {
    CHECK(queue.try_push(i));
  }
  CHECK(!queue.try_push(8));
  CHECK(queue.size() == 8);
  for (int i = 0; i < 8; ++i) {
    int value = -1;
    CHECK(queue.try_pop(value));
    CHECK(value == i);
  }
  int value = 0;
  CHECK(!queue.try_pop(value));
  CHECK(queue.empty());
  CHECK(queue.try_push(42));
  CHECK(queue.try_pop(value));
  CHECK(value == 42);

  SpscQueue<std::unique_ptr<int>> move_only(2);
  CHECK(move_only.try_push(std::make_unique<int>(77)));
  std::unique_ptr<int> pointer;
  CHECK(move_only.try_pop(pointer));
  CHECK(pointer != nullptr && *pointer == 77);
}

void test_spsc_cross_thread_ten_million() {
  constexpr std::uint64_t kCount = 10000000;
  md::SpscQueue<std::uint64_t> queue(1024);
  std::uint64_t produced = 0;
  std::thread producer([&] {
    while (produced < kCount) {
      if (queue.try_push(produced)) {
        ++produced;
      } else {
        std::this_thread::yield();
      }
    }
  });

  std::uint64_t consumed = 0;
  bool ordered = true;
  while (consumed < kCount) {
    std::uint64_t value = 0;
    if (queue.try_pop(value)) {
      ordered = ordered && value == consumed;
      ++consumed;
    } else {
      std::this_thread::yield();
    }
  }
  producer.join();
  CHECK(produced == kCount);
  CHECK(consumed == kCount);
  CHECK(ordered);
  CHECK(queue.empty());
}

void test_protocol_fragmentation_and_sequences() {
  using namespace md::custom;
  CHECK(crc32(reinterpret_cast<const std::uint8_t*>("123456789"), 9) == 0xCBF43926U);

  CustomEncoder encoder(7);
  const auto heartbeat0 = encoder.encode_heartbeat(10, 20);
  CHECK(heartbeat0.size() == kHeartbeatFrameSize);
  CHECK(encoder.next_sequence() == 1);
  const auto trade1 = encoder.encode_trade(make_trade());
  CHECK(trade1.size() == kTradeFrameSize);
  CHECK(encoder.next_sequence() == 2);
  const auto snapshot = encoder.encode_snapshot(make_snapshot());
  CHECK(snapshot.size() == kSnapshotFrameSize);
  CHECK(encoder.next_sequence() == 3);
  const auto heartbeat1 = encoder.encode_heartbeat(30, 40);
  CHECK(encoder.next_sequence() == 3);
  const auto trade2 = encoder.encode_trade(make_trade(123460));
  CHECK(encoder.next_sequence() == 4);

  CHECK(trade1[0] == 0x4D && trade1[1] == 0x44 && trade1[2] == 0x4B && trade1[3] == 0x46);
  CHECK(trade1[4] == kVersion);
  CHECK(trade1[6] == 0 && trade1[7] == kTradeFrameSize);

  std::vector<std::uint8_t> stream;
  for (const auto* frame : {&heartbeat0, &trade1, &snapshot, &heartbeat1, &trade2}) {
    append(stream, *frame);
  }

  CustomDecoder fragmented_decoder;
  std::vector<DecodedFrame> fragmented;
  for (const auto byte : stream) {
    fragmented_decoder.feed(&byte, 1, [&](const DecodedFrame& decoded) {
      fragmented.push_back(decoded);
    });
  }
  CHECK(fragmented_decoder.buffered_bytes() == 0);
  CHECK(fragmented.size() == 5);
  for (const auto& decoded : fragmented) {
    CHECK(decoded.status == DecodeStatus::Ok);
  }
  CHECK(fragmented[0].frame.type == MessageType::Heartbeat);
  CHECK(fragmented[1].frame.sequence == 1);
  CHECK(fragmented[2].frame.sequence == 2);
  CHECK(fragmented[3].frame.sequence == 3);
  CHECK(fragmented[4].frame.sequence == 3);
  CHECK(fragmented_decoder.expected_sequence(7) == 4);

  const auto& trade = fragmented[1].frame;
  CHECK(trade.channel_id == 7);
  CHECK(trade.exchange_ts_ns == 1700000000123456789LL);
  CHECK(trade.send_mono_ns == 456789);
  CHECK(trade.event.instrument_id == 600000);
  CHECK(trade.event.trade_price == 123450);
  CHECK(trade.event.trade_quantity == 3200);
  CHECK(trade.event.side == md::Side::Buy);
  CHECK(trade.event.order_reference == 998877);
  CHECK(trade.event.bid_order_reference == 111);
  CHECK(trade.event.ask_order_reference == 222);

  const auto& book = fragmented[2].frame.event;
  CHECK(book.depth == 5);
  for (std::size_t i = 0; i < kSnapshotLevels; ++i) {
    CHECK(book.bid_prices[i] == static_cast<std::int64_t>(10000 - i));
    CHECK(book.ask_prices[i] == static_cast<std::int64_t>(10100 + i));
    CHECK(book.bid_quantities[i] == static_cast<std::int64_t>(100 + i));
    CHECK(book.ask_quantities[i] == static_cast<std::int64_t>(200 + i));
  }

  CustomDecoder coalesced_decoder;
  const auto coalesced = coalesced_decoder.feed(stream);
  CHECK(coalesced.size() == 5);
  CHECK(coalesced_decoder.stats().decoded_frames == 5);
  CHECK(coalesced_decoder.stats().heartbeat_frames == 2);
  CHECK(coalesced_decoder.stats().trade_frames == 2);
  CHECK(coalesced_decoder.stats().snapshot_frames == 1);

  const auto duplicate = coalesced_decoder.feed(trade1);
  CHECK(duplicate.size() == 1);
  CHECK(duplicate[0].status == DecodeStatus::Duplicate);
  CHECK(coalesced_decoder.expected_sequence(7) == 4);
  CHECK(coalesced_decoder.stats().duplicate_frames == 1);

  encoder.set_next_sequence(9);
  const auto gap_trade = encoder.encode_trade(make_trade());
  const auto gap = coalesced_decoder.feed(gap_trade);
  CHECK(gap.size() == 1);
  CHECK(gap[0].status == DecodeStatus::Gap);
  CHECK(coalesced_decoder.expected_sequence(7) == 10);
  CHECK(coalesced_decoder.stats().gap_frames == 1);

  CustomEncoder other_channel(8);
  const auto other_trade = other_channel.encode_trade(make_trade());
  const auto other = coalesced_decoder.feed(other_trade);
  CHECK(other.size() == 1 && other[0].status == DecodeStatus::Ok);
  CHECK(coalesced_decoder.expected_sequence(8) == 2);
  CHECK(coalesced_decoder.expected_sequence(7) == 10);
}

void test_protocol_invalid_input_statistics() {
  using namespace md::custom;
  const auto valid = CustomEncoder(3).encode_trade(make_trade());

  {
    auto bad = valid;
    bad[40] ^= 0x01;
    CustomDecoder decoder;
    CHECK(decoder.feed(bad).empty());
    CHECK(decoder.stats().invalid_crc == 1);
    CHECK(decoder.feed(valid).size() == 1);
  }
  {
    auto bad = valid;
    bad[0] ^= 0xFF;
    append(bad, valid);
    CustomDecoder decoder;
    CHECK(decoder.feed(bad).size() == 1);
    CHECK(decoder.stats().invalid_magic >= 1);
    CHECK(decoder.stats().bytes_discarded >= kTradeFrameSize);
  }
  {
    auto bad = valid;
    bad[4] = 2;
    CustomDecoder decoder;
    CHECK(decoder.feed(bad).empty());
    CHECK(decoder.stats().invalid_version == 1);
  }
  {
    auto bad = valid;
    bad[5] = 99;
    CustomDecoder decoder;
    CHECK(decoder.feed(bad).empty());
    CHECK(decoder.stats().invalid_type == 1);
  }
  {
    auto bad = valid;
    bad[6] = 0;
    bad[7] = 95;
    CustomDecoder decoder;
    CHECK(decoder.feed(bad).empty());
    CHECK(decoder.stats().invalid_length == 1);
  }
  {
    auto bad = valid;
    bad[6] = 0x10;
    bad[7] = 0x01;
    CustomDecoder decoder;
    CHECK(decoder.feed(bad).empty());
    CHECK(decoder.stats().invalid_length == 1);
  }
  {
    auto bad = valid;
    bad[kHeaderSize + 12] = 9;
    rewrite_crc(bad);
    CustomDecoder decoder;
    CHECK(decoder.feed(bad).empty());
    CHECK(decoder.stats().invalid_field == 1);
  }
  {
    CustomEncoder encoder(3);
    auto bad = encoder.encode_snapshot(make_snapshot());
    bad[kHeaderSize + 12] = 4;
    rewrite_crc(bad);
    CustomDecoder decoder;
    CHECK(decoder.feed(bad).empty());
    CHECK(decoder.stats().invalid_field == 1);
  }
}

void test_tcp_loopback_integration() {
  using namespace md::custom;
  CustomTcpServer server(2000);
  CHECK(server.start(0));
  CHECK(server.running());
  CHECK(server.port() != 0);
  CustomTcpClient client(2000);
  CHECK(client.connect(server.port()));
  CHECK(client.connected());
  CHECK(server.wait_for_peer());

  CustomEncoder client_encoder(11);
  const auto heartbeat = client_encoder.encode_heartbeat(1, 2);
  const auto trade = client_encoder.encode_trade(make_trade());
  const auto snapshot = client_encoder.encode_snapshot(make_snapshot());
  std::vector<std::uint8_t> request;
  append(request, heartbeat);
  append(request, trade);
  append(request, snapshot);

  CHECK(client.send(request.data(), 1));
  CHECK(client.send(request.data() + 1, 13));
  CHECK(client.send(request.data() + 14, request.size() - 14));
  const auto wall_time_ns = [] {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
  };
  const auto before_receive_ns = wall_time_ns();
  CustomDecoder server_decoder;
  std::vector<DecodedFrame> server_frames;
  std::array<std::uint8_t, 37> buffer{};
  std::int64_t kernel_time_ns = 0;
  for (int iteration = 0; server_frames.size() < 3 && iteration < 1000; ++iteration) {
    const auto count = server.receive(buffer.data(), buffer.size(), -1, &kernel_time_ns);
    CHECK(count > 0);
    server_decoder.feed(buffer.data(), static_cast<std::size_t>(count),
                        [&](const DecodedFrame& decoded) { server_frames.push_back(decoded); });
  }
  const auto after_receive_ns = wall_time_ns();
  CHECK(kernel_time_ns > 0);
  // 内核软件时间戳应与用户态墙钟同量级，允许 1ms 的采样误差。
  CHECK(kernel_time_ns >= before_receive_ns - 1000000);
  CHECK(kernel_time_ns <= after_receive_ns + 1000000);
  CHECK(server.last_receive_time_ns() == kernel_time_ns);
  CHECK(server_frames.size() == 3);
  CHECK(server_frames[0].frame.type == MessageType::Heartbeat);
  CHECK(server_frames[1].frame.type == MessageType::Trade);
  CHECK(server_frames[2].frame.type == MessageType::Snapshot);
  CHECK(server_frames[2].frame.event.depth == 5);

  CustomEncoder server_encoder(12);
  std::vector<std::uint8_t> response = server_encoder.encode_trade(make_trade(999));
  append(response, server_encoder.encode_heartbeat(3, 4));
  CHECK(server.send(response));
  CustomDecoder client_decoder;
  std::vector<DecodedFrame> client_frames;
  for (int iteration = 0; client_frames.size() < 2 && iteration < 1000; ++iteration) {
    const auto count = client.receive(buffer.data(), 11);
    CHECK(count > 0);
    client_decoder.feed(buffer.data(), static_cast<std::size_t>(count),
                        [&](const DecodedFrame& decoded) { client_frames.push_back(decoded); });
  }
  CHECK(client_frames.size() == 2);
  CHECK(client_frames[0].frame.event.trade_price == 999);
  CHECK(client_frames[1].frame.type == MessageType::Heartbeat);

  std::vector<std::uint8_t> bulk(256 * 1024);
  for (std::size_t i = 0; i < bulk.size(); ++i) {
    bulk[i] = static_cast<std::uint8_t>(i * 131U + 17U);
  }
  std::atomic<bool> bulk_sent{false};
  std::thread sender([&] { bulk_sent.store(client.send(bulk)); });
  std::vector<std::uint8_t> received;
  received.reserve(bulk.size());
  bool receive_ok = true;
  for (int iteration = 0; received.size() < bulk.size() && iteration < 100000; ++iteration) {
    const auto count = server.receive(buffer.data(), buffer.size());
    if (count <= 0) {
      receive_ok = false;
      break;
    }
    received.insert(received.end(), buffer.data(), buffer.data() + count);
  }
  sender.join();
  CHECK(bulk_sent.load());
  CHECK(receive_ok);
  CHECK(received == bulk);

  client.stop();
  CHECK(!client.connected());
  server.stop();
  CHECK(!server.running());
}

}  // namespace

int main() {
  const std::vector<std::pair<const char*, void (*)()>> tests = {
      {"spsc_basics", test_spsc_basics},
      {"spsc_cross_thread_ten_million", test_spsc_cross_thread_ten_million},
      {"protocol_fragmentation_and_sequences", test_protocol_fragmentation_and_sequences},
      {"protocol_invalid_input_statistics", test_protocol_invalid_input_statistics},
      {"tcp_loopback_integration", test_tcp_loopback_integration},
  };

  int failures = 0;
  for (const auto& [name, test] : tests) {
    try {
      test();
      std::cout << "[PASS] " << name << '\n';
    } catch (const std::exception& error) {
      ++failures;
      std::cerr << "[FAIL] " << name << ": " << error.what() << '\n';
    }
  }
  std::cout << "custom_spsc_tests: " << (tests.size() - static_cast<std::size_t>(failures)) << "/"
            << tests.size() << " passed\n";
  return failures == 0 ? 0 : 1;
}
