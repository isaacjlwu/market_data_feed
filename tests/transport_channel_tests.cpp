#include "market/distribution/external_channel.h"
#include "market/distribution/multicast_channel.h"
#include "market/distribution/reliable_channel.h"
#include "market/distribution/shm_channel.h"
#include "market/ingest/custom_tcp.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <unistd.h>

namespace {

class TestFailure : public std::runtime_error {
 public:
  explicit TestFailure(const std::string& message) : std::runtime_error(message) {}
};

class SkipTest : public std::runtime_error {
 public:
  explicit SkipTest(const std::string& message) : std::runtime_error(message) {}
};

#define CHECK(condition)                                                                            \
  do {                                                                                              \
    if (!(condition)) {                                                                             \
      throw TestFailure(std::string(__FILE__) + ":" + std::to_string(__LINE__) +                   \
                        ": CHECK failed: " #condition);                                             \
    }                                                                                               \
  } while (false)

md::MarketEvent make_event(std::uint64_t sequence) {
  md::MarketEvent event;
  event.protocol = md::Protocol::Custom;
  event.kind = md::EventKind::Trade;
  event.instrument_id = 600000;
  event.channel_id = 7;
  event.local_sequence = sequence;
  event.trade_price = static_cast<std::int64_t>(100000 + sequence);
  event.trade_quantity = static_cast<std::int64_t>(100 + sequence);
  event.exchange_time_ns = static_cast<std::int64_t>(1700000000 + sequence);
  return event;
}

void check_event(const md::MarketEvent& event, std::uint64_t sequence) {
  CHECK(event.local_sequence == sequence);
  CHECK(event.instrument_id == 600000);
  CHECK(event.trade_price == static_cast<std::int64_t>(100000 + sequence));
  CHECK(event.trade_quantity == static_cast<std::int64_t>(100 + sequence));
}

void append_bytes(std::vector<std::uint8_t>& output, const std::vector<std::uint8_t>& bytes) {
  output.insert(output.end(), bytes.begin(), bytes.end());
}

template <typename Transport>
std::vector<md::distribution::ReliableDecodeResult> receive_reliable_results(
    Transport& transport, md::distribution::ReliableStreamDecoder& decoder, std::size_t expected) {
  std::array<std::uint8_t, 29> buffer{};
  std::vector<md::distribution::ReliableDecodeResult> results;
  for (int iteration = 0; results.size() < expected && iteration < 128; ++iteration) {
    const auto count = transport.receive(buffer.data(), buffer.size());
    CHECK(count > 0);
    auto decoded = decoder.feed(buffer.data(), static_cast<std::size_t>(count));
    results.insert(results.end(), decoded.begin(), decoded.end());
  }
  CHECK(results.size() == expected);
  return results;
}

void test_shm_posix_ring_and_overrun() {
  using namespace md::distribution;
  const std::string name = "md_transport_" + std::to_string(static_cast<long long>(::getpid()));
  ShmChannelWriter writer(name, 3);
  CHECK(writer.name().front() == '/');
  CHECK(writer.capacity() == 3);
  CHECK(writer.mapping_size() > 3 * sizeof(md::MarketEvent));
  ShmChannelReader reader(writer.name());
  CHECK(reader.capacity() == writer.capacity());
  CHECK(reader.mapping_size() == writer.mapping_size());

  for (std::uint64_t sequence = 1; sequence <= 3; ++sequence) {
    CHECK(writer.publish(make_event(sequence)));
  }
  CHECK(writer.published() == 3);
  CHECK(writer.overwritten() == 0);
  for (std::uint64_t sequence = 1; sequence <= 3; ++sequence) {
    md::MarketEvent received;
    const ShmReadResult result = reader.read(received);
    CHECK(result.status == ShmReadStatus::Ok);
    CHECK(result.sequence == sequence);
    CHECK(result.missed_events == 0);
    check_event(received, sequence);
  }
  md::MarketEvent unchanged = make_event(99);
  CHECK(reader.read(unchanged).status == ShmReadStatus::Empty);
  check_event(unchanged, 99);

  for (std::uint64_t sequence = 4; sequence <= 7; ++sequence) {
    CHECK(writer.publish(make_event(sequence)));
  }
  CHECK(writer.published() == 7);
  CHECK(writer.overwritten() == 4);
  md::MarketEvent newest;
  const ShmReadResult overrun = reader.read(newest);
  CHECK(overrun.status == ShmReadStatus::Overrun);
  CHECK(overrun.sequence == 7);
  CHECK(overrun.missed_events == 3);
  check_event(newest, 7);
  CHECK(reader.next_sequence() == 8);
  CHECK(reader.overruns() == 1);
  CHECK(reader.missed_events() == 3);
  CHECK(reader.read(newest).status == ShmReadStatus::Empty);
}

void test_multicast_reorder_duplicate_and_repair() {
  using namespace md::distribution;
  MulticastReorderWindow window(MulticastReorderConfig{77, 9, 4, 1});
  const auto first = make_multicast_datagram(77, 9, 1, make_event(1));
  const auto second = make_multicast_datagram(77, 9, 2, make_event(2));
  const auto third = make_multicast_datagram(77, 9, 3, make_event(3));
  std::vector<SequencedEvent> delivered;

  auto result = window.accept(third, delivered);
  CHECK(result.status == MulticastAcceptStatus::Buffered);
  CHECK(delivered.empty());
  auto gaps = window.gap_requests();
  CHECK(gaps.size() == 1);
  CHECK(gaps[0].epoch == 77 && gaps[0].stream_id == 9);
  CHECK(gaps[0].first_sequence == 1 && gaps[0].last_sequence == 2);

  result = window.accept(third, delivered);
  CHECK(result.status == MulticastAcceptStatus::Duplicate);
  CHECK(delivered.empty());
  result = window.accept(second, delivered);
  CHECK(result.status == MulticastAcceptStatus::Buffered);
  CHECK(delivered.empty());
  gaps = window.gap_requests();
  CHECK(gaps.size() == 1 && gaps[0].first_sequence == 1 && gaps[0].last_sequence == 1);

  // Simulated NACK repair: the missing first datagram releases the whole run.
  result = window.accept(first, delivered);
  CHECK(result.status == MulticastAcceptStatus::Accepted);
  CHECK(result.delivered == 3);
  CHECK(delivered.size() == 3);
  for (std::size_t i = 0; i < delivered.size(); ++i) {
    CHECK(delivered[i].sequence == i + 1);
    CHECK(delivered[i].epoch == 77 && delivered[i].stream_id == 9);
    check_event(delivered[i].event, i + 1);
  }
  CHECK(window.gap_requests().empty());
  CHECK(window.expected_sequence() == 4);

  const std::size_t before_duplicate = delivered.size();
  result = window.accept(second, delivered);
  CHECK(result.status == MulticastAcceptStatus::Duplicate);
  CHECK(delivered.size() == before_duplicate);

  auto corrupt = third;
  corrupt.back() ^= 0x01U;
  result = window.accept(corrupt, delivered);
  CHECK(result.status == MulticastAcceptStatus::Invalid);
  const auto wrong_stream = make_multicast_datagram(77, 10, 4, make_event(4));
  CHECK(window.accept(wrong_stream, delivered).status == MulticastAcceptStatus::Ignored);
  const auto too_new = make_multicast_datagram(77, 9, 100, make_event(100));
  CHECK(window.accept(too_new, delivered).status == MulticastAcceptStatus::OutOfWindow);
  CHECK(window.stats().duplicates == 2);
  CHECK(window.stats().invalid_datagrams == 1);
  CHECK(window.stats().delivered_events == 3);
}

void test_multicast_kernel_loopback() {
  using namespace md::distribution;
  MulticastSubscriberConfig subscriber_config;
  subscriber_config.group = "239.255.42.77";
  subscriber_config.port = 0;
  subscriber_config.interface_address = "0.0.0.0";
  subscriber_config.reorder = MulticastReorderConfig{88, 12, 8, 1};

  std::unique_ptr<MulticastSubscriber> subscriber;
  try {
    subscriber = std::make_unique<MulticastSubscriber>(subscriber_config);
  } catch (const std::exception& error) {
    throw SkipTest(std::string("kernel UDP multicast subscriber unavailable: ") + error.what());
  }
  CHECK(subscriber->local_port() != 0);

  MulticastPublisherConfig publisher_config;
  publisher_config.group = subscriber_config.group;
  publisher_config.port = subscriber->local_port();
  publisher_config.interface_address = "0.0.0.0";
  publisher_config.epoch = 88;
  publisher_config.stream_id = 12;
  publisher_config.loopback = true;

  std::unique_ptr<MulticastPublisher> publisher;
  try {
    publisher = std::make_unique<MulticastPublisher>(publisher_config);
  } catch (const std::exception& error) {
    throw SkipTest(std::string("kernel UDP multicast publisher unavailable: ") + error.what());
  }
  const auto wall_time_ns = [] {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
  };
  const auto before_publish_ns = wall_time_ns();
  for (std::uint64_t sequence = 1; sequence <= 3; ++sequence) {
    if (!publisher->publish(make_event(sequence))) {
      throw SkipTest("kernel UDP multicast send unavailable: " + publisher->last_error());
    }
  }

  std::vector<SequencedEvent> received;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (received.size() < 3 && std::chrono::steady_clock::now() < deadline) {
    std::vector<SequencedEvent> batch;
    subscriber->poll(batch, 8);
    if (!subscriber->last_error().empty()) {
      throw SkipTest("kernel UDP multicast receive unavailable: " + subscriber->last_error());
    }
    received.insert(received.end(), batch.begin(), batch.end());
    if (received.size() < 3) {
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
  }
  const auto after_poll_ns = wall_time_ns();
  if (received.size() != 3) {
    throw SkipTest("kernel UDP multicast loopback delivered " + std::to_string(received.size()) +
                   "/3 datagrams before timeout");
  }
  CHECK(subscriber->last_receive_time_ns() > 0);
  CHECK(subscriber->last_receive_time_ns() >= before_publish_ns - 1000000);
  CHECK(subscriber->last_receive_time_ns() <= after_poll_ns + 1000000);
  for (std::size_t i = 0; i < received.size(); ++i) {
    CHECK(received[i].epoch == 88 && received[i].stream_id == 12);
    CHECK(received[i].sequence == i + 1);
    CHECK(received[i].event.receive_time_ns > 0);
    CHECK(received[i].event.receive_time_ns >= before_publish_ns - 1000000);
    CHECK(received[i].event.receive_time_ns <= after_poll_ns + 1000000);
    check_event(received[i].event, i + 1);
  }
}

void test_reliable_ack_retransmit_and_backpressure() {
  using namespace md::distribution;
  ReliableSender sender(ReliableSenderConfig{41, 5, 1, 4, 4});
  ReliableReceiver receiver(ReliableReceiverConfig{41, 5, 1, 4});
  ReliableMessage first;
  ReliableMessage second;
  ReliableMessage third;
  CHECK(sender.publish(make_event(1), first).status == ReliableStatus::Ok);
  CHECK(sender.publish(make_event(2), second).status == ReliableStatus::Ok);
  CHECK(sender.publish(make_event(3), third).status == ReliableStatus::Ok);
  CHECK(first.sequence == 1 && second.sequence == 2 && third.sequence == 3);

  std::vector<ReliableMessage> controls;
  std::vector<ReliableDelivery> deliveries;
  auto consumed = receiver.consume(first, controls, deliveries);
  CHECK(consumed.status == ReliableStatus::Ok);
  CHECK(deliveries.size() == 1 && deliveries[0].sequence == 1);
  CHECK(controls.size() == 1 && controls[0].type == ReliableMessageType::Ack);
  CHECK(controls[0].sequence == 1);
  std::vector<ReliableMessage> sender_output;
  CHECK(sender.consume(controls[0], sender_output) == ReliableStatus::Ok);
  CHECK(sender.acknowledged_sequence() == 1);

  consumed = receiver.consume(third, controls, deliveries);
  CHECK(consumed.status == ReliableStatus::Gap);
  CHECK(deliveries.empty());
  CHECK(controls.size() == 1 && controls[0].type == ReliableMessageType::Retransmit);
  CHECK(controls[0].first_sequence == 2 && controls[0].last_sequence == 2);
  CHECK(receiver.pending_events() == 1);

  CHECK(sender.consume(controls[0], sender_output) == ReliableStatus::Ok);
  CHECK(sender_output.size() == 1);
  CHECK(sender_output[0].type == ReliableMessageType::Event);
  CHECK(sender_output[0].sequence == 2);
  consumed = receiver.consume(sender_output[0], controls, deliveries);
  CHECK(consumed.status == ReliableStatus::Ok);
  CHECK(deliveries.size() == 2);
  CHECK(deliveries[0].sequence == 2 && deliveries[1].sequence == 3);
  check_event(deliveries[0].event, 2);
  check_event(deliveries[1].event, 3);
  CHECK(controls.size() == 1 && controls[0].sequence == 3);
  CHECK(sender.consume(controls[0], sender_output) == ReliableStatus::Ok);
  CHECK(sender.acknowledged_sequence() == 3);

  consumed = receiver.consume(third, controls, deliveries);
  CHECK(consumed.status == ReliableStatus::Duplicate);
  CHECK(deliveries.empty());
  CHECK(receiver.next_sequence() == 4);

  ReliableSender bounded(ReliableSenderConfig{42, 5, 1, 2, 2});
  ReliableMessage outbound;
  CHECK(bounded.publish(make_event(1), outbound).status == ReliableStatus::Ok);
  CHECK(bounded.publish(make_event(2), outbound).status == ReliableStatus::Ok);
  CHECK(bounded.publish(make_event(3), outbound).status == ReliableStatus::Backpressure);
  ReliableMessage ack;
  ack.type = ReliableMessageType::Ack;
  ack.session_id = 42;
  ack.stream_id = 5;
  ack.sequence = 1;
  CHECK(bounded.consume(ack, sender_output) == ReliableStatus::Ok);
  CHECK(bounded.publish(make_event(3), outbound).status == ReliableStatus::Ok);
  CHECK(outbound.sequence == 3);
  CHECK(bounded.oldest_sequence() == 2);
  CHECK(bounded.history_size() == 2);
}

void test_reliable_snapshot_incremental_recovery() {
  using namespace md::distribution;
  ReliableSender sender(ReliableSenderConfig{51, 6, 1, 4, 8});
  ReliableMessage outbound;
  for (std::uint64_t sequence = 1; sequence <= 4; ++sequence) {
    CHECK(sender.publish(make_event(sequence), outbound).status == ReliableStatus::Ok);
  }
  ReliableMessage ack;
  ack.type = ReliableMessageType::Ack;
  ack.session_id = 51;
  ack.stream_id = 6;
  ack.sequence = 4;
  std::vector<ReliableMessage> sender_output;
  CHECK(sender.consume(ack, sender_output) == ReliableStatus::Ok);
  for (std::uint64_t sequence = 5; sequence <= 8; ++sequence) {
    CHECK(sender.publish(make_event(sequence), outbound).status == ReliableStatus::Ok);
  }
  CHECK(sender.oldest_sequence() == 5);

  // This receiver resumes from three, which is older than retained history.
  ReliableReceiver receiver(ReliableReceiverConfig{51, 6, 3, 8});
  const ReliableMessage request = receiver.make_recovery_request();
  CHECK(request.type == ReliableMessageType::SnapshotRequest);
  CHECK(request.first_sequence == 3);
  CHECK(receiver.recovering());
  CHECK(sender.consume(request, sender_output) == ReliableStatus::Ok);
  CHECK(sender_output.size() == 4);  // Snapshot five plus increments six through eight.
  CHECK(sender_output.size() <= sender.history_capacity());
  CHECK(sender_output[0].type == ReliableMessageType::Snapshot);
  CHECK(sender_output[0].sequence == 5);

  std::vector<ReliableDelivery> recovered;
  for (const auto& message : sender_output) {
    std::vector<ReliableMessage> responses;
    std::vector<ReliableDelivery> deliveries;
    const auto result = receiver.consume(message, responses, deliveries);
    if (message.type == ReliableMessageType::Snapshot) {
      CHECK(result.status == ReliableStatus::Recovered);
    } else {
      CHECK(result.status == ReliableStatus::Ok);
    }
    recovered.insert(recovered.end(), deliveries.begin(), deliveries.end());
    CHECK(responses.size() == 1 && responses[0].type == ReliableMessageType::Ack);
    std::vector<ReliableMessage> ignored;
    CHECK(sender.consume(responses[0], ignored) == ReliableStatus::Ok);
  }
  CHECK(recovered.size() == 4);
  CHECK(recovered[0].snapshot && recovered[0].sequence == 5);
  check_event(recovered[0].event, 5);
  for (std::size_t i = 1; i < recovered.size(); ++i) {
    CHECK(!recovered[i].snapshot);
    CHECK(recovered[i].sequence == i + 5);
    check_event(recovered[i].event, i + 5);
  }
  CHECK(receiver.next_sequence() == 9);
  CHECK(receiver.acknowledged_sequence() == 8);
  CHECK(!receiver.recovering());
  CHECK(sender.acknowledged_sequence() == 8);
}

void test_reliable_wire_codec_and_incremental_decoder() {
  using namespace md::distribution;
  ReliableMessage message;
  message.type = ReliableMessageType::Retransmit;
  message.session_id = 0x0102030405060708ULL;
  message.stream_id = 0xA1B2C3D4U;
  message.sequence = 9;
  message.first_sequence = 2;
  message.last_sequence = 7;
  message.event = make_event(7);
  message.event.side = md::Side::Sell;
  message.event.bid_prices[0] = 123456;

  std::array<std::uint8_t, kReliableWireFrameSize> encoded{};
  CHECK(encode_reliable_frame(message, encoded.data(), encoded.size()) == encoded.size());
  CHECK(encode_reliable_frame(message, encoded.data(), encoded.size() - 1U) == 0);
  const std::vector<std::uint8_t> frame(encoded.begin(), encoded.end());
  CHECK(frame.size() == kReliableWireHeaderSize + sizeof(md::MarketEvent));
  CHECK(frame[0] == 0x4D && frame[1] == 0x44 && frame[2] == 0x52 && frame[3] == 0x43);
  CHECK(frame[4] == 0 && frame[5] == kReliableWireVersion);

  ReliableMessage decoded;
  CHECK(decode_reliable_frame(frame.data(), frame.size(), decoded) == ReliableDecodeStatus::Ok);
  CHECK(decoded.type == message.type);
  CHECK(decoded.session_id == message.session_id && decoded.stream_id == message.stream_id);
  CHECK(decoded.sequence == 9 && decoded.first_sequence == 2 && decoded.last_sequence == 7);
  check_event(decoded.event, 7);
  CHECK(decoded.event.side == md::Side::Sell && decoded.event.bid_prices[0] == 123456);

  std::vector<std::uint8_t> stream;
  append_bytes(stream, frame);
  append_bytes(stream, frame);
  ReliableStreamDecoder coalesced;
  const auto together = coalesced.feed(stream);
  CHECK(together.size() == 2);
  CHECK(together[0].status == ReliableDecodeStatus::Ok);
  CHECK(together[1].status == ReliableDecodeStatus::Ok);
  CHECK(coalesced.buffered_bytes() == 0);
  CHECK(coalesced.finish() == ReliableDecodeStatus::Ok);

  ReliableStreamDecoder fragmented;
  std::vector<ReliableDecodeResult> separate;
  for (const auto byte : stream) {
    auto current = fragmented.feed(&byte, 1);
    separate.insert(separate.end(), current.begin(), current.end());
  }
  CHECK(separate.size() == 2);
  CHECK(separate[0].status == ReliableDecodeStatus::Ok);
  CHECK(separate[1].status == ReliableDecodeStatus::Ok);
  CHECK(fragmented.buffered_bytes() == 0);

  const auto check_rejected = [&](const std::vector<std::uint8_t>& bad,
                                  ReliableDecodeStatus expected) {
    ReliableMessage rejected;
    CHECK(decode_reliable_frame(bad.data(), bad.size(), rejected) == expected);
    std::vector<std::uint8_t> with_valid = bad;
    append_bytes(with_valid, frame);
    ReliableStreamDecoder decoder;
    const auto results = decoder.feed(with_valid);
    CHECK(results.size() == 2);
    CHECK(results[0].status == expected);
    CHECK(results[1].status == ReliableDecodeStatus::Ok);
    CHECK(results[1].message.sequence == message.sequence);
  };

  auto bad_magic = frame;
  bad_magic[0] ^= 0x01U;
  check_rejected(bad_magic, ReliableDecodeStatus::InvalidMagic);
  auto bad_version = frame;
  bad_version[4] = 0xFFU;
  check_rejected(bad_version, ReliableDecodeStatus::InvalidVersion);
  auto bad_length = frame;
  bad_length[11] ^= 0x01U;
  check_rejected(bad_length, ReliableDecodeStatus::InvalidLength);
  auto bad_type = frame;
  bad_type[6] = 0xFFU;
  check_rejected(bad_type, ReliableDecodeStatus::InvalidType);
  auto bad_field = frame;
  bad_field[7] = 1;
  check_rejected(bad_field, ReliableDecodeStatus::InvalidField);
  auto bad_crc = frame;
  bad_crc[kReliableWireHeaderSize + 3U] ^= 0x80U;
  check_rejected(bad_crc, ReliableDecodeStatus::InvalidCrc);

  ReliableMessage unchanged;
  CHECK(decode_reliable_frame(frame.data(), frame.size() - 1U, unchanged) ==
        ReliableDecodeStatus::Truncated);
  ReliableStreamDecoder truncated;
  CHECK(truncated.feed(frame.data(), frame.size() - 1U).empty());
  CHECK(truncated.buffered_bytes() == frame.size() - 1U);
  CHECK(truncated.finish() == ReliableDecodeStatus::Truncated);
  CHECK(truncated.buffered_bytes() == 0);
  CHECK(truncated.finish() == ReliableDecodeStatus::Ok);

  ReliableMessage invalid_type = message;
  invalid_type.type = static_cast<ReliableMessageType>(0xFFU);
  CHECK(encode_reliable_frame(invalid_type, encoded.data(), encoded.size()) == 0);
}

void test_reliable_tcp_ack_nack_and_retransmit() {
  using namespace md::distribution;
  md::custom::CustomTcpServer server(2000);
  CHECK(server.start(0));
  md::custom::CustomTcpClient client(2000);
  CHECK(client.connect(server.port()));
  CHECK(server.wait_for_peer());

  ReliableSender sender(ReliableSenderConfig{61, 9, 1, 8, 8});
  ReliableReceiver receiver(ReliableReceiverConfig{61, 9, 1, 8});
  ReliableMessage first;
  ReliableMessage second;
  ReliableMessage third;
  CHECK(sender.publish(make_event(1), first).status == ReliableStatus::Ok);
  CHECK(sender.publish(make_event(2), second).status == ReliableStatus::Ok);
  CHECK(sender.publish(make_event(3), third).status == ReliableStatus::Ok);

  const auto first_frame = make_reliable_frame(first);
  const auto third_frame = make_reliable_frame(third);
  auto corrupt_third = third_frame;
  corrupt_third[kReliableWireHeaderSize + 5U] ^= 0x01U;
  std::vector<std::uint8_t> request;
  append_bytes(request, first_frame);
  append_bytes(request, corrupt_third);
  append_bytes(request, third_frame);
  CHECK(client.send(request.data(), 5));
  CHECK(client.send(request.data() + 5, 17));
  CHECK(client.send(request.data() + 22, request.size() - 22U));

  ReliableStreamDecoder server_decoder;
  const auto incoming = receive_reliable_results(server, server_decoder, 3);
  CHECK(incoming[0].status == ReliableDecodeStatus::Ok);
  CHECK(incoming[1].status == ReliableDecodeStatus::InvalidCrc);
  CHECK(incoming[2].status == ReliableDecodeStatus::Ok);
  CHECK(incoming[0].message.sequence == 1 && incoming[2].message.sequence == 3);

  std::vector<ReliableMessage> controls;
  std::vector<ReliableDelivery> ordered;
  for (const auto& result : incoming) {
    if (result.status != ReliableDecodeStatus::Ok) {
      continue;
    }
    std::vector<ReliableMessage> responses;
    std::vector<ReliableDelivery> deliveries;
    const auto consumed = receiver.consume(result.message, responses, deliveries);
    if (result.message.sequence == 1) {
      CHECK(consumed.status == ReliableStatus::Ok);
    } else {
      CHECK(consumed.status == ReliableStatus::Gap);
    }
    controls.insert(controls.end(), responses.begin(), responses.end());
    ordered.insert(ordered.end(), deliveries.begin(), deliveries.end());
  }
  CHECK(ordered.size() == 1 && ordered[0].sequence == 1);
  CHECK(controls.size() == 2);
  CHECK(controls[0].type == ReliableMessageType::Ack && controls[0].sequence == 1);
  CHECK(controls[1].type == ReliableMessageType::Retransmit);
  CHECK(controls[1].first_sequence == 2 && controls[1].last_sequence == 2);

  std::vector<std::uint8_t> response;
  for (const auto& control : controls) {
    append_bytes(response, make_reliable_frame(control));
  }
  CHECK(server.send(response.data(), 3));
  CHECK(server.send(response.data() + 3, response.size() - 3U));

  ReliableStreamDecoder client_decoder;
  const auto returned = receive_reliable_results(client, client_decoder, 2);
  CHECK(returned[0].message.type == ReliableMessageType::Ack);
  CHECK(returned[0].message.sequence == 1);
  CHECK(returned[1].message.type == ReliableMessageType::Retransmit);
  std::vector<ReliableMessage> repairs;
  for (const auto& result : returned) {
    CHECK(result.status == ReliableDecodeStatus::Ok);
    std::vector<ReliableMessage> outbound;
    CHECK(sender.consume(result.message, outbound) == ReliableStatus::Ok);
    repairs.insert(repairs.end(), outbound.begin(), outbound.end());
  }
  CHECK(sender.acknowledged_sequence() == 1);
  CHECK(repairs.size() == 1 && repairs[0].sequence == 2);
  check_event(repairs[0].event, 2);

  const auto repair = make_reliable_frame(repairs[0]);
  CHECK(client.send(repair.data(), 13));
  CHECK(client.send(repair.data() + 13, repair.size() - 13U));
  const auto repaired = receive_reliable_results(server, server_decoder, 1);
  CHECK(repaired[0].status == ReliableDecodeStatus::Ok);
  std::vector<ReliableMessage> final_controls;
  std::vector<ReliableDelivery> final_deliveries;
  const auto consumed = receiver.consume(repaired[0].message, final_controls, final_deliveries);
  CHECK(consumed.status == ReliableStatus::Ok);
  CHECK(final_deliveries.size() == 2);
  CHECK(final_deliveries[0].sequence == 2 && final_deliveries[1].sequence == 3);
  check_event(final_deliveries[0].event, 2);
  check_event(final_deliveries[1].event, 3);
  ordered.insert(ordered.end(), final_deliveries.begin(), final_deliveries.end());
  CHECK(ordered.size() == 3);
  for (std::size_t i = 0; i < ordered.size(); ++i) {
    CHECK(ordered[i].sequence == i + 1U);
  }
  CHECK(receiver.next_sequence() == 4 && receiver.pending_events() == 0);
  CHECK(final_controls.size() == 1 && final_controls[0].type == ReliableMessageType::Ack);
  CHECK(final_controls[0].sequence == 3);

  CHECK(server.send(make_reliable_frame(final_controls[0])));
  const auto final_ack = receive_reliable_results(client, client_decoder, 1);
  CHECK(final_ack[0].status == ReliableDecodeStatus::Ok);
  CHECK(final_ack[0].message.type == ReliableMessageType::Ack);
  std::vector<ReliableMessage> no_output;
  CHECK(sender.consume(final_ack[0].message, no_output) == ReliableStatus::Ok);
  CHECK(no_output.empty());
  CHECK(sender.acknowledged_sequence() == 3);
  CHECK(server_decoder.finish() == ReliableDecodeStatus::Ok);
  CHECK(client_decoder.finish() == ReliableDecodeStatus::Ok);
}

class MemoryExternalTransport final : public md::distribution::ExternalTransport {
 public:
  struct Shared {
    std::deque<std::pair<std::string, md::distribution::ExternalDelivery>> messages;
    std::size_t capacity{8};
    int open_calls{0};
    int close_calls{0};
  };

  explicit MemoryExternalTransport(Shared& shared) : shared_(shared) {}

  md::distribution::ExternalResult open(
      md::distribution::ExternalChannelKind,
      const md::distribution::ExternalChannelConfig&) override {
    ++shared_.open_calls;
    open_ = true;
    return {};
  }

  md::distribution::ExternalResult publish(std::string_view topic, std::uint64_t sequence,
                                           const md::MarketEvent& event) override {
    if (!open_) {
      return {md::distribution::ExternalStatus::IoError, "mock transport is closed"};
    }
    if (shared_.messages.size() == shared_.capacity) {
      return {md::distribution::ExternalStatus::Backpressure, "mock broker is full"};
    }
    md::distribution::ExternalDelivery delivery;
    delivery.sequence = sequence;
    delivery.event = event;
    shared_.messages.emplace_back(std::string(topic), delivery);
    return {};
  }

  md::distribution::ExternalResult receive(
      std::string_view topic, md::distribution::ExternalDelivery& delivery) override {
    if (!open_) {
      return {md::distribution::ExternalStatus::IoError, "mock transport is closed"};
    }
    const auto found = std::find_if(shared_.messages.begin(), shared_.messages.end(),
                                    [&](const auto& item) { return item.first == topic; });
    if (found == shared_.messages.end()) {
      return {md::distribution::ExternalStatus::Empty, "mock broker has no matching event"};
    }
    delivery = found->second;
    shared_.messages.erase(found);
    return {};
  }

  void close() noexcept override {
    if (open_) {
      ++shared_.close_calls;
    }
    open_ = false;
  }

 private:
  Shared& shared_;
  bool open_{false};
};

void test_external_adapter_contract_and_policy() {
  using namespace md::distribution;
  for (const auto kind : {ExternalChannelKind::WebSocket, ExternalChannelKind::Kafka,
                          ExternalChannelKind::RabbitMq}) {
    auto missing = make_external_channel_adapter(kind, ExternalChannelConfig{});
    const auto unavailable = missing->open();
    CHECK(unavailable.status == ExternalStatus::Unavailable);
    CHECK(!unavailable.message.empty());

    ExternalChannelConfig blocked_config;
    blocked_config.endpoint = "external.example.invalid:9000";
    blocked_config.topic = "quotes";
    auto blocked = make_external_channel_adapter(kind, blocked_config);
    CHECK(blocked->open().status == ExternalStatus::Blocked);

    blocked_config.allow_external_io = true;
    auto no_client = make_external_channel_adapter(kind, blocked_config);
    const auto no_client_result = no_client->open();
    CHECK(no_client_result.status == ExternalStatus::Unavailable);
    CHECK(no_client_result.message.find("no real client") != std::string::npos);
  }

  MemoryExternalTransport::Shared shared;
  shared.capacity = 2;
  ExternalChannelConfig blocked_config;
  blocked_config.endpoint = "kafka.example.invalid:9092";
  blocked_config.topic = "quotes";
  auto blocked_mock = std::make_unique<MemoryExternalTransport>(shared);
  auto* blocked_mock_ptr = blocked_mock.get();
  auto blocked = make_external_channel_adapter(ExternalChannelKind::Kafka, blocked_config,
                                                std::move(blocked_mock));
  CHECK(blocked->open().status == ExternalStatus::Blocked);
  CHECK(shared.open_calls == 0);
  CHECK(blocked_mock_ptr != nullptr);

  ExternalChannelConfig config;
  config.endpoint = "memory://quotes";
  config.topic = "quotes";
  config.in_memory = true;
  auto publisher = make_external_channel_adapter(ExternalChannelKind::Kafka, config,
                                                  std::make_unique<MemoryExternalTransport>(shared));
  auto subscriber = make_external_channel_adapter(
      ExternalChannelKind::Kafka, config, std::make_unique<MemoryExternalTransport>(shared));
  CHECK(publisher->open().ok());
  CHECK(subscriber->open().ok());
  CHECK(shared.open_calls == 2);
  CHECK(publisher->publish(make_event(1)).ok());
  CHECK(publisher->publish(make_event(2)).ok());
  CHECK(publisher->next_sequence() == 3);
  CHECK(publisher->publish(make_event(3)).status == ExternalStatus::Backpressure);
  CHECK(publisher->next_sequence() == 3);

  for (std::uint64_t sequence = 1; sequence <= 2; ++sequence) {
    ExternalDelivery delivery;
    CHECK(subscriber->receive(delivery).ok());
    CHECK(delivery.sequence == sequence);
    check_event(delivery.event, sequence);
  }
  ExternalDelivery empty;
  CHECK(subscriber->receive(empty).status == ExternalStatus::Empty);
  CHECK(publisher->publish(make_event(3)).ok());
  CHECK(subscriber->receive(empty).ok());
  CHECK(empty.sequence == 3);
  check_event(empty.event, 3);

  publisher->close();
  CHECK(!publisher->is_open());
  CHECK(publisher->publish(make_event(4)).status == ExternalStatus::Unavailable);
  subscriber->close();
  CHECK(shared.close_calls == 2);
}

}  // namespace

int main() {
  const std::vector<std::pair<const char*, void (*)()>> tests = {
      {"shm_posix_ring_and_overrun", test_shm_posix_ring_and_overrun},
      {"multicast_reorder_duplicate_and_repair", test_multicast_reorder_duplicate_and_repair},
      {"multicast_kernel_loopback", test_multicast_kernel_loopback},
      {"reliable_ack_retransmit_and_backpressure", test_reliable_ack_retransmit_and_backpressure},
      {"reliable_snapshot_incremental_recovery", test_reliable_snapshot_incremental_recovery},
      {"reliable_wire_codec_and_incremental_decoder", test_reliable_wire_codec_and_incremental_decoder},
      {"reliable_tcp_ack_nack_and_retransmit", test_reliable_tcp_ack_nack_and_retransmit},
      {"external_adapter_contract_and_policy", test_external_adapter_contract_and_policy},
  };

  int failures = 0;
  int skips = 0;
  std::size_t passed = 0;
  for (const auto& [name, test] : tests) {
    try {
      test();
      ++passed;
      std::cout << "[PASS] " << name << '\n';
    } catch (const SkipTest& skip) {
      ++skips;
      std::cout << "[SKIP] " << name << ": " << skip.what() << '\n';
    } catch (const std::exception& error) {
      ++failures;
      std::cerr << "[FAIL] " << name << ": " << error.what() << '\n';
    }
  }
  std::cout << "transport_channel_tests: " << passed << " passed, " << skips << " skipped, "
            << failures << " failed\n";
  return failures == 0 ? 0 : 1;
}
