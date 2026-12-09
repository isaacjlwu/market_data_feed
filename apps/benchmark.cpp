#include "market/ingest/custom_protocol.h"
#include "market/ingest/custom_tcp.h"
#include "market/distribution/legacy_dispatcher.h"
#include "market/distribution/timestamp.h"
#include "market/storage/journal.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <unistd.h>

namespace {

namespace fs = std::filesystem;
using md::MarketEvent;
using md::custom::CustomDecoder;
using md::custom::CustomEncoder;
using md::custom::DecodedFrame;

constexpr std::size_t kWarmupMessages = 100000;
constexpr std::size_t kMeasuredMessages = 1000000;
constexpr std::size_t kKernelLatencyWarmupMessages = 2000;
constexpr std::size_t kKernelLatencyMessages = 20000;
constexpr std::size_t kKernelLatencyPacingNs = 100000;
constexpr std::size_t kRounds = 5;
constexpr std::size_t kTcpQueueCapacity = 65536;
constexpr std::size_t kJournalQueueCapacity = 65536;
constexpr auto kOperationTimeout = std::chrono::seconds(120);

std::int64_t mono_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

std::string json_escape(const std::string& input) {
  std::string output;
  output.reserve(input.size() + 8);
  for (const char raw : input) {
    const auto value = static_cast<unsigned char>(raw);
    switch (value) {
      case '"': output += "\\\""; break;
      case '\\': output += "\\\\"; break;
      case '\b': output += "\\b"; break;
      case '\f': output += "\\f"; break;
      case '\n': output += "\\n"; break;
      case '\r': output += "\\r"; break;
      case '\t': output += "\\t"; break;
      default:
        if (value < 0x20) {
          constexpr char digits[] = "0123456789abcdef";
          output += "\\u00";
          output += digits[(value >> 4U) & 0x0fU];
          output += digits[value & 0x0fU];
        } else {
          output += static_cast<char>(value);
        }
    }
  }
  return output;
}

class TemporaryDirectory {
 public:
  TemporaryDirectory() {
    auto pattern = fs::temp_directory_path() / "project1-benchmark-XXXXXX";
    std::string text = pattern.string();
    std::vector<char> writable(text.begin(), text.end());
    writable.push_back('\0');
    char* created = ::mkdtemp(writable.data());
    if (created == nullptr) {
      throw std::runtime_error("mkdtemp failed");
    }
    path = created;
  }

  ~TemporaryDirectory() {
    std::error_code ignored;
    fs::remove_all(path, ignored);
  }

  fs::path path;
};

MarketEvent make_trade(std::uint64_t sequence, std::int64_t send_mono_ns) {
  MarketEvent event{};
  event.kind = md::EventKind::Trade;
  event.continuity = md::Continuity::Strict;
  event.instrument_id = static_cast<std::uint32_t>(600000 + sequence % 1000);
  event.channel_id = 17;
  event.price_scale = 10000;
  event.quantity_scale = 100;
  event.local_sequence = sequence;
  event.source_sequence = static_cast<std::int64_t>(sequence);
  event.exchange_time_ns = 1700000000000000000LL +
                           static_cast<std::int64_t>(sequence % 1000000);
  event.send_mono_ns = send_mono_ns;
  event.side = sequence % 2 == 0 ? md::Side::Sell : md::Side::Buy;
  event.trade_price = 100000 + static_cast<std::int64_t>(sequence % 10000);
  event.trade_quantity = 100 + static_cast<std::int64_t>(sequence % 1000);
  event.last_price = event.trade_price;
  event.order_reference = 9000000 + sequence;
  event.bid_order_reference = 1000000 + sequence;
  event.ask_order_reference = 2000000 + sequence;
  return event;
}

MarketEvent normalize(const DecodedFrame& decoded) {
  if (decoded.status != md::custom::DecodeStatus::Ok ||
      decoded.frame.type != md::custom::MessageType::Trade) {
    throw std::runtime_error("decoded frame is not a new Trade");
  }
  MarketEvent event = decoded.frame.event;
  event.local_sequence = decoded.frame.sequence;
  event.receive_time_ns = mono_ns();
  return event;
}

std::uint64_t hash_bytes(std::uint64_t hash, const void* data, std::size_t size) {
  const auto* bytes = static_cast<const std::byte*>(data);
  for (std::size_t index = 0; index < size; ++index) {
    hash ^= std::to_integer<unsigned>(bytes[index]);
    hash *= 1099511628211ULL;
  }
  return hash;
}

std::string hash_string(std::uint64_t hash) {
  std::ostringstream output;
  output << "fnv1a64:" << std::hex << std::setfill('0') << std::setw(16) << hash;
  return output.str();
}

struct Target {
  double min_median_throughput;
  std::uint64_t max_median_p99_ns;
  std::uint64_t max_median_p999_ns;
};

struct Round {
  std::uint64_t warmup_ns{0};
  std::uint64_t elapsed_ns{0};
  double throughput{0.0};
  std::size_t latency_samples{0};
  std::uint64_t p50_ns{0};
  std::uint64_t p99_ns{0};
  std::uint64_t p999_ns{0};
  std::map<std::string, std::uint64_t> numbers;
  std::map<std::string, std::string> strings;
};

struct Scenario {
  std::string name;
  std::string throughput_unit;
  std::string latency_scope;
  Target target{};
  std::vector<Round> rounds;
  std::map<std::string, std::uint64_t> numbers;
  std::map<std::string, std::string> strings;
};

Round summarize_round(std::uint64_t warmup_ns, std::uint64_t elapsed_ns,
                      std::vector<std::uint64_t>&& latencies,
                      std::uint64_t message_count = kMeasuredMessages) {
  if (elapsed_ns == 0 || latencies.empty()) {
    throw std::runtime_error("invalid zero-duration or empty measurement");
  }
  std::sort(latencies.begin(), latencies.end());
  const auto percentile = [&](std::size_t numerator, std::size_t denominator) {
    const std::size_t rank =
        (latencies.size() * numerator + denominator - 1) / denominator;
    return latencies[rank - 1];
  };
  Round result;
  result.warmup_ns = warmup_ns;
  result.elapsed_ns = elapsed_ns;
  result.throughput = static_cast<double>(message_count) * 1000000000.0 /
                      static_cast<double>(elapsed_ns);
  result.latency_samples = latencies.size();
  result.p50_ns = percentile(50, 100);
  result.p99_ns = percentile(99, 100);
  result.p999_ns = percentile(999, 1000);
  return result;
}

std::uint64_t decode_range(CustomDecoder& decoder,
                           const std::vector<std::uint8_t>& stream,
                           std::size_t first_message, std::size_t count,
                           std::vector<std::uint64_t>* samples,
                           std::uint64_t& checksum) {
  constexpr std::array<std::size_t, 4> kChunks{1, 7, 23, 65};
  static_assert(kChunks[0] + kChunks[1] + kChunks[2] + kChunks[3] ==
                md::custom::kTradeFrameSize);
  const std::int64_t started = mono_ns();
  for (std::size_t index = 0; index < count; ++index) {
    const std::int64_t operation_started = mono_ns();
    const std::size_t frame_offset =
        (first_message + index) * md::custom::kTradeFrameSize;
    std::size_t chunk_offset = 0;
    std::size_t emitted = 0;
    for (const std::size_t chunk_size : kChunks) {
      decoder.feed(stream.data() + frame_offset + chunk_offset, chunk_size,
                   [&](const DecodedFrame& decoded) {
                     const MarketEvent event = normalize(decoded);
                     checksum ^= static_cast<std::uint64_t>(event.trade_price) ^
                                 static_cast<std::uint64_t>(event.trade_quantity) ^
                                 event.order_reference;
                     ++emitted;
                   });
      chunk_offset += chunk_size;
    }
    if (emitted != 1) {
      throw std::runtime_error("incremental Trade did not emit exactly once");
    }
    if (samples != nullptr) {
      const std::int64_t latency = mono_ns() - operation_started;
      if (latency < 0) {
        throw std::runtime_error("monotonic decode latency is negative");
      }
      (*samples)[index] = static_cast<std::uint64_t>(latency);
    }
  }
  const std::int64_t elapsed = mono_ns() - started;
  if (elapsed <= 0) {
    throw std::runtime_error("decode elapsed time is not positive");
  }
  return static_cast<std::uint64_t>(elapsed);
}

Scenario run_custom_decode() {
  Scenario scenario{"custom_decode", "messages/s", "incremental_decode_and_normalize",
                    {2000000.0, 0, 0}, {}, {}, {}};
  scenario.strings["feed_chunks_bytes"] = "1,7,23,65";
  scenario.numbers["frame_bytes"] = md::custom::kTradeFrameSize;
  for (std::size_t round = 0; round < kRounds; ++round) {
    const std::size_t total = kWarmupMessages + kMeasuredMessages;
    std::vector<std::uint8_t> stream(total * md::custom::kTradeFrameSize);
    CustomEncoder encoder(17);
    const std::int64_t prepare_started = mono_ns();
    for (std::size_t index = 0; index < total; ++index) {
      const auto frame = encoder.encode_trade(make_trade(
          index + 1, static_cast<std::int64_t>(1000 + index)));
      if (frame.size() != md::custom::kTradeFrameSize) {
        throw std::runtime_error("encoder did not produce a 96-byte Trade");
      }
      std::memcpy(stream.data() + index * frame.size(), frame.data(), frame.size());
    }
    const auto prepare_ns = static_cast<std::uint64_t>(mono_ns() - prepare_started);
    std::vector<std::uint64_t> samples(kMeasuredMessages);
    CustomDecoder decoder;
    std::uint64_t checksum = 0;
    const std::uint64_t warmup_ns =
        decode_range(decoder, stream, 0, kWarmupMessages, nullptr, checksum);
    checksum = 0;
    const std::uint64_t elapsed_ns =
        decode_range(decoder, stream, kWarmupMessages, kMeasuredMessages, &samples,
                     checksum);
    const auto& stats = decoder.stats();
    if (decoder.buffered_bytes() != 0 || stats.decoded_frames != total ||
        stats.trade_frames != total || stats.duplicate_frames != 0 ||
        stats.gap_frames != 0 || stats.invalid_crc != 0 ||
        stats.invalid_field != 0) {
      throw std::runtime_error("custom_decode correctness verification failed");
    }
    Round result = summarize_round(warmup_ns, elapsed_ns, std::move(samples));
    result.numbers["prepare_ns"] = prepare_ns;
    result.numbers["decoded_frames_total"] = stats.decoded_frames;
    result.strings["checksum"] = hash_string(checksum);
    scenario.rounds.push_back(std::move(result));
  }
  return scenario;
}

struct TcpTransfer {
  std::uint64_t elapsed_ns{0};
  std::uint64_t flush_ns{0};
  std::uint64_t validation_ns{0};
  std::uint64_t append_retries{0};
  std::uint64_t journal_accepted{0};
  std::uint64_t journal_written{0};
  std::uint64_t journal_records{0};
  std::uint64_t journal_hash{0};
  std::vector<std::uint64_t> samples;
  std::vector<std::uint64_t> kernel_samples;
};

std::uint64_t replay_hash(const md::ReplayResult& replay) {
  std::uint64_t hash = hash_bytes(1469598103934665603ULL,
                                  &replay.from_sequence,
                                  sizeof(replay.from_sequence));
  for (const auto& event : replay.events) {
    hash = hash_bytes(hash, &event, sizeof(event));
  }
  for (const auto& quote : replay.latest_quotes) {
    hash = hash_bytes(hash, &quote, sizeof(quote));
  }
  return hash;
}

void verify_replay(const md::ReplayResult& replay, std::size_t expected_records) {
  if (replay.recovery.status != md::RecoveryStatus::Ok ||
      replay.events.size() != expected_records ||
      replay.recovery.records != expected_records ||
      replay.recovery.last_local_sequence != expected_records) {
    throw std::runtime_error("journal replay is incomplete or corrupt");
  }
  for (std::size_t index = 0; index < replay.events.size(); ++index) {
    const auto& event = replay.events[index];
    if (event.local_sequence != index + 1 || event.record_index != index ||
        event.source_sequence != static_cast<std::int64_t>(index + 1) ||
        event.kind != md::EventKind::Trade) {
      throw std::runtime_error("journal replay record mismatch");
    }
  }
}

TcpTransfer run_tcp_transfer(std::size_t count, bool collect_samples,
                             const fs::path* journal_path,
                             bool validate_journal, std::size_t pacing_ns = 0) {
  using md::custom::CustomTcpClient;
  using md::custom::CustomTcpServer;
  CustomTcpServer server(100);
  CustomTcpClient client(2000);
  if (!server.start(0) || !client.connect(server.port()) ||
      !server.wait_for_peer(2000)) {
    throw std::runtime_error("TCP loopback setup failed: " + server.last_error() +
                             " / " + client.last_error());
  }

  md::Dispatcher dispatcher;
  const auto subscriber = dispatcher.subscribe(
      {kTcpQueueCapacity, md::OverflowPolicy::DISCONNECT_SLOW, {}});
  std::unique_ptr<md::AsyncJournal> journal;
  if (journal_path != nullptr) {
    journal = std::make_unique<md::AsyncJournal>(*journal_path,
                                                 kJournalQueueCapacity);
  }

  TcpTransfer result;
  if (collect_samples) {
    result.samples.resize(count);
    result.kernel_samples.reserve(count);
  }
  std::atomic<bool> abort{false};
  std::atomic<std::int64_t> first_send{0};
  std::exception_ptr sender_error;
  std::exception_ptr io_error;
  std::exception_ptr consumer_error;

  std::thread sender([&] {
    try {
      CustomEncoder encoder(17);
      constexpr std::size_t kFramesPerWrite = 16;
      std::vector<std::uint8_t> pending;
      pending.reserve(kFramesPerWrite * md::custom::kTradeFrameSize);
      for (std::size_t index = 0; index < count && !abort.load(); ++index) {
        const std::int64_t sent = mono_ns();
        if (index == 0) {
          first_send.store(sent);
        }
        const auto frame = encoder.encode_trade(make_trade(index + 1, sent));
        pending.insert(pending.end(), frame.begin(), frame.end());
        if (pending.size() == kFramesPerWrite * md::custom::kTradeFrameSize ||
            index + 1 == count) {
          if (!client.send(pending, 2000)) {
            throw std::runtime_error("TCP send failed: " + client.last_error());
          }
          pending.clear();
          if (pacing_ns != 0) {
            std::this_thread::sleep_for(std::chrono::nanoseconds(pacing_ns));
          }
        }
      }
    } catch (...) {
      sender_error = std::current_exception();
      abort.store(true);
    }
  });

  std::thread io_thread([&] {
    try {
      CustomDecoder decoder;
      std::array<std::uint8_t, 65536> buffer{};
      std::size_t decoded_count = 0;
      const auto deadline = std::chrono::steady_clock::now() + kOperationTimeout;
      while (decoded_count < count && !abort.load()) {
        std::int64_t kernel_time_ns = 0;
        const auto received =
            server.receive(buffer.data(), buffer.size(), 50, &kernel_time_ns);
        if (received < 0) {
          throw std::runtime_error("TCP receive failed: " + server.last_error());
        }
        if (received == 0) {
          if (std::chrono::steady_clock::now() >= deadline) {
            throw std::runtime_error("TCP receive deadline exceeded");
          }
          continue;
        }
        decoder.feed(buffer.data(), static_cast<std::size_t>(received),
                     [&](const DecodedFrame& decoded) {
                       MarketEvent event = normalize(decoded);
                       // 用内核收包时间戳作为 receive 起点；缺失时保留 normalize 的默认值。
                       if (kernel_time_ns > 0) {
                         event.receive_time_ns = kernel_time_ns;
                       }
                       const auto report = dispatcher.publish(event);
                       if (report.matched != 1 || report.delivered != 1 ||
                           report.dropped != 0 || report.disconnected != 0) {
                         throw std::runtime_error("TCP dispatcher dropped an event");
                       }
                       ++decoded_count;
                     });
      }
      if (decoded_count != count && !abort.load()) {
        throw std::runtime_error("TCP decode count is incomplete");
      }
    } catch (...) {
      io_error = std::current_exception();
      abort.store(true);
    }
  });

  std::size_t consumed = 0;
  std::int64_t consumer_finished = 0;
  try {
    MarketEvent event{};
    const auto deadline = std::chrono::steady_clock::now() + kOperationTimeout;
    while (consumed < count && !abort.load()) {
      if (!dispatcher.drain_one(subscriber, event)) {
        if (std::chrono::steady_clock::now() >= deadline) {
          throw std::runtime_error("TCP consumer deadline exceeded");
        }
        std::this_thread::yield();
        continue;
      }
      if (event.local_sequence != consumed + 1 ||
          event.source_sequence != static_cast<std::int64_t>(consumed + 1)) {
        throw std::runtime_error("TCP consumer sequence mismatch");
      }
      if (journal != nullptr) {
        for (;;) {
          const auto assigned = journal->append(event);
          if (assigned.has_value()) {
            if (*assigned != consumed + 1) {
              throw std::runtime_error("journal sequence mismatch");
            }
            break;
          }
          if (journal->stats().failed) {
            throw std::runtime_error("journal failed during append");
          }
          if (std::chrono::steady_clock::now() >= deadline) {
            throw std::runtime_error("journal append deadline exceeded");
          }
          ++result.append_retries;
          std::this_thread::yield();
        }
      }
      if (collect_samples) {
        // 下游进程接收到标准化事件的时刻；直接取 CLOCK_REALTIME，与内核
        // SO_TIMESTAMPNS 同源，避免 TSC 校准漂移污染差值。
        event.consume_time_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count();
        const std::int64_t latency = mono_ns() - event.send_mono_ns;
        if (latency < 0) {
          throw std::runtime_error("monotonic TCP latency is negative");
        }
        result.samples[consumed] = static_cast<std::uint64_t>(latency);
        // 内核软件收包时间戳 -> 下游消费，排除发送端与网络传输。
        if (event.receive_time_ns > 0 && event.consume_time_ns > event.receive_time_ns) {
          result.kernel_samples.push_back(
              static_cast<std::uint64_t>(event.consume_time_ns - event.receive_time_ns));
        }
      }
      ++consumed;
    }
    consumer_finished = mono_ns();
  } catch (...) {
    consumer_error = std::current_exception();
    abort.store(true);
  }

  sender.join();
  io_thread.join();
  client.stop();
  server.stop();
  if (sender_error != nullptr) {
    std::rethrow_exception(sender_error);
  }
  if (io_error != nullptr) {
    std::rethrow_exception(io_error);
  }
  if (consumer_error != nullptr) {
    std::rethrow_exception(consumer_error);
  }
  if (consumed != count) {
    throw std::runtime_error("TCP transfer ended before all events were consumed");
  }
  const std::int64_t started = first_send.load();
  if (started <= 0 || consumer_finished <= started) {
    throw std::runtime_error("invalid TCP measurement timestamps");
  }
  result.elapsed_ns = static_cast<std::uint64_t>(consumer_finished - started);
  const auto dispatch_stats = dispatcher.stats(subscriber);
  if (dispatch_stats.delivered != count || dispatch_stats.drained != count ||
      dispatch_stats.dropped != 0 || dispatch_stats.disconnected != 0) {
    throw std::runtime_error("TCP dispatcher statistics mismatch");
  }

  if (journal != nullptr) {
    const std::int64_t flush_started = mono_ns();
    if (!journal->flush()) {
      throw std::runtime_error("journal flush failed");
    }
    result.flush_ns = static_cast<std::uint64_t>(mono_ns() - flush_started);
    const auto stats = journal->stats();
    result.journal_accepted = stats.accepted;
    result.journal_written = stats.written;
    if (stats.failed || stats.accepted != count || stats.written != count ||
        stats.dropped != result.append_retries) {
      throw std::runtime_error("journal statistics mismatch after flush");
    }
    if (validate_journal) {
      const std::int64_t validation_started = mono_ns();
      const auto replayed = md::AsyncJournal::replay(*journal_path);
      verify_replay(replayed, count);
      result.journal_records = replayed.events.size();
      result.journal_hash = replay_hash(replayed);
      result.validation_ns =
          static_cast<std::uint64_t>(mono_ns() - validation_started);
    }
    journal->close();
  }
  return result;
}

Scenario run_custom_tcp_one_consumer() {
  Scenario scenario{"custom_tcp_one_consumer", "messages/s",
                    "send_mono_ns_to_fast_consumer", {500000.0, 100000, 500000}, {}, {}, {}};
  scenario.strings["transport"] = "IPv4_loopback_CustomTcp_epoll";
  scenario.strings["kernel_latency_scope"] = "kernel_receive_ns_to_consumer";
  scenario.strings["kernel_receive_time_source"] = "SO_TIMESTAMPNS";
  scenario.numbers["consumer_count"] = 1;
  scenario.numbers["journal_enabled"] = 0;
  for (std::size_t round = 0; round < kRounds; ++round) {
    auto warmup = run_tcp_transfer(kWarmupMessages, false, nullptr, false);
    auto measured =
        run_tcp_transfer(kMeasuredMessages, true, nullptr, false);
    const bool has_kernel_samples = !measured.kernel_samples.empty();
    Round kernel = has_kernel_samples
                       ? summarize_round(warmup.elapsed_ns, measured.elapsed_ns,
                                         std::move(measured.kernel_samples))
                       : Round{};
    Round result = summarize_round(warmup.elapsed_ns, measured.elapsed_ns,
                                   std::move(measured.samples));
    result.numbers["dispatcher_delivered"] = kMeasuredMessages;
    if (has_kernel_samples) {
      result.numbers["kernel_latency_samples"] = kernel.latency_samples;
      result.numbers["kernel_p50_ns"] = kernel.p50_ns;
      result.numbers["kernel_p99_ns"] = kernel.p99_ns;
      result.numbers["kernel_p999_ns"] = kernel.p999_ns;
    }
    scenario.rounds.push_back(std::move(result));
  }
  return scenario;
}

Scenario run_custom_tcp_kernel_latency() {
  Scenario scenario{"custom_tcp_kernel_latency", "messages/s",
                    "kernel_receive_ns_to_consumer", {0.0, 0, 0}, {}, {}, {}};
  scenario.strings["transport"] = "IPv4_loopback_CustomTcp_epoll_paced";
  scenario.strings["kernel_receive_time_source"] = "SO_TIMESTAMPNS";
  scenario.numbers["consumer_count"] = 1;
  scenario.numbers["pacing_ns"] = kKernelLatencyPacingNs;
  for (std::size_t round = 0; round < kRounds; ++round) {
    auto warmup = run_tcp_transfer(kKernelLatencyWarmupMessages, false, nullptr, false,
                                   kKernelLatencyPacingNs);
    auto measured = run_tcp_transfer(kKernelLatencyMessages, true, nullptr, false,
                                     kKernelLatencyPacingNs);
    if (measured.kernel_samples.size() != kKernelLatencyMessages) {
      throw std::runtime_error("kernel receive timestamp missing on paced TCP path");
    }
    Round result = summarize_round(warmup.elapsed_ns, measured.elapsed_ns,
                                   std::move(measured.kernel_samples),
                                   kKernelLatencyMessages);
    result.numbers["timestamped_messages"] = result.latency_samples;
    result.numbers["pacing_ns"] = kKernelLatencyPacingNs;
    scenario.rounds.push_back(std::move(result));
  }
  return scenario;
}

Scenario run_custom_tcp_journal() {
  Scenario scenario{"custom_tcp_journal", "messages/s",
                    "send_mono_ns_to_consumer_and_journal_accept",
                    {300000.0, 250000, 1000000}, {}, {}, {}};
  scenario.strings["transport"] = "IPv4_loopback_CustomTcp_epoll";
  scenario.numbers["consumer_count"] = 1;
  scenario.numbers["journal_enabled"] = 1;
  for (std::size_t round = 0; round < kRounds; ++round) {
    TemporaryDirectory temporary;
    const auto warmup_path = temporary.path / "warmup.log";
    const auto measured_path = temporary.path / "measured.log";
    auto warmup = run_tcp_transfer(kWarmupMessages, false, &warmup_path, false);
    auto measured =
        run_tcp_transfer(kMeasuredMessages, true, &measured_path, true);
    Round result = summarize_round(warmup.elapsed_ns, measured.elapsed_ns,
                                   std::move(measured.samples));
    result.numbers["flush_ns"] = measured.flush_ns;
    result.numbers["validation_ns"] = measured.validation_ns;
    result.numbers["append_retries"] = measured.append_retries;
    result.numbers["journal_accepted"] = measured.journal_accepted;
    result.numbers["journal_written"] = measured.journal_written;
    result.numbers["journal_records"] = measured.journal_records;
    result.strings["journal_hash"] = hash_string(measured.journal_hash);
    scenario.rounds.push_back(std::move(result));
  }
  return scenario;
}

struct DispatchTransfer {
  std::uint64_t elapsed_ns{0};
  std::uint64_t slow_delivered{0};
  std::uint64_t slow_disconnected{0};
  std::uint64_t fast_delivered{0};
  std::vector<std::uint64_t> samples;
};

DispatchTransfer run_dispatch_transfer(std::size_t count, bool collect_samples,
                                       bool include_slow = true) {
  md::Dispatcher dispatcher;
  std::array<md::SubscriberId, 3> fast{};
  for (auto& id : fast) {
    id = dispatcher.subscribe(
        {kTcpQueueCapacity, md::OverflowPolicy::DISCONNECT_SLOW, {}});
  }
  const std::optional<md::SubscriberId> slow =
      include_slow ? std::optional<md::SubscriberId>(dispatcher.subscribe(
                         {1024, md::OverflowPolicy::DISCONNECT_SLOW, {}}))
                   : std::nullopt;

  std::array<std::vector<std::uint64_t>, 3> consumer_samples;
  if (collect_samples) {
    for (auto& samples : consumer_samples) {
      samples.resize(count);
    }
  }
  std::array<std::size_t, 3> consumed{};
  std::array<std::int64_t, 3> finished{};
  std::array<std::exception_ptr, 3> errors;
  std::atomic<bool> start{false};
  std::atomic<bool> abort{false};
  std::atomic<std::size_t> ready{0};
  std::array<std::thread, 3> consumers;
  for (std::size_t consumer = 0; consumer < fast.size(); ++consumer) {
    consumers[consumer] = std::thread([&, consumer] {
      ready.fetch_add(1);
      while (!start.load() && !abort.load()) {
        std::this_thread::yield();
      }
      try {
        MarketEvent event{};
        const auto deadline = std::chrono::steady_clock::now() + kOperationTimeout;
        while (consumed[consumer] < count && !abort.load()) {
          if (!dispatcher.drain_one(fast[consumer], event)) {
            if (!dispatcher.is_active(fast[consumer])) {
              throw std::runtime_error("fast consumer was disconnected");
            }
            if (std::chrono::steady_clock::now() >= deadline) {
              throw std::runtime_error("dispatcher consumer deadline exceeded");
            }
            std::this_thread::yield();
            continue;
          }
          const std::size_t expected = consumed[consumer] + 1;
          if (event.local_sequence != expected ||
              event.source_sequence != static_cast<std::int64_t>(expected)) {
            throw std::runtime_error("fast consumer sequence mismatch");
          }
          if (collect_samples) {
            const std::int64_t latency = mono_ns() - event.send_mono_ns;
            if (latency < 0) {
              throw std::runtime_error("monotonic dispatcher latency is negative");
            }
            consumer_samples[consumer][consumed[consumer]] =
                static_cast<std::uint64_t>(latency);
          }
          consumed[consumer] = expected;
        }
        finished[consumer] = mono_ns();
      } catch (...) {
        errors[consumer] = std::current_exception();
        abort.store(true);
      }
    });
  }

  std::exception_ptr publisher_error;
  std::int64_t first_send = 0;
  try {
    const auto wait_deadline = std::chrono::steady_clock::now() + kOperationTimeout;
    while (ready.load() != fast.size()) {
      if (std::chrono::steady_clock::now() >= wait_deadline) {
        throw std::runtime_error("dispatcher consumer startup deadline exceeded");
      }
      std::this_thread::yield();
    }
    start.store(true);
    for (std::size_t index = 0; index < count && !abort.load(); ++index) {
      const std::int64_t sent = mono_ns();
      if (index == 0) {
        first_send = sent;
      }
      MarketEvent event = make_trade(index + 1, sent);
      dispatcher.publish(event);
      if ((index + 1) % 1024 == 0) {
        std::this_thread::yield();
      }
    }
  } catch (...) {
    publisher_error = std::current_exception();
    abort.store(true);
  }
  for (auto& consumer : consumers) {
    consumer.join();
  }
  if (publisher_error != nullptr) {
    std::rethrow_exception(publisher_error);
  }
  for (const auto& error : errors) {
    if (error != nullptr) {
      std::rethrow_exception(error);
    }
  }

  DispatchTransfer result;
  result.fast_delivered = 0;
  std::int64_t last_finished = 0;
  for (std::size_t consumer = 0; consumer < fast.size(); ++consumer) {
    const auto stats = dispatcher.stats(fast[consumer]);
    if (consumed[consumer] != count || !stats.active ||
        stats.delivered != count || stats.drained != count ||
        stats.dropped != 0 || stats.disconnected != 0) {
      throw std::runtime_error("slow consumer affected a fast consumer");
    }
    result.fast_delivered += stats.delivered;
    last_finished = std::max(last_finished, finished[consumer]);
  }
  md::SubscriberStats slow_stats{};
  if (slow.has_value()) {
    slow_stats = dispatcher.stats(*slow);
    if (slow_stats.active || slow_stats.delivered != 1024 ||
        slow_stats.disconnected != 1 || slow_stats.drained != 0) {
      throw std::runtime_error("slow consumer isolation statistics mismatch");
    }
    const auto controls = dispatcher.take_control_events();
    if (controls.size() != 1 || controls.front().subscriber_id != *slow ||
        controls.front().result != md::ControlResult::DISCONNECT_SLOW) {
      throw std::runtime_error("slow consumer control event mismatch");
    }
    result.slow_delivered = slow_stats.delivered;
    result.slow_disconnected = slow_stats.disconnected;
  }
  if (first_send <= 0 || last_finished <= first_send) {
    throw std::runtime_error("invalid dispatcher measurement timestamps");
  }
  result.elapsed_ns = static_cast<std::uint64_t>(last_finished - first_send);

  if (collect_samples) {
    result.samples.resize(count);
    for (std::size_t index = 0; index < count; ++index) {
      result.samples[index] = std::max({consumer_samples[0][index],
                                        consumer_samples[1][index],
                                        consumer_samples[2][index]});
    }
  }
  if (slow.has_value()) {
    MarketEvent slow_event{};
    for (std::size_t index = 0; index < slow_stats.delivered; ++index) {
      if (!dispatcher.drain_one(*slow, slow_event) ||
          slow_event.local_sequence != index + 1) {
        throw std::runtime_error("slow consumer retained sequence mismatch");
      }
    }
  }
  return result;
}

Scenario run_dispatcher_three_fast_one_slow() {
  Scenario scenario{"dispatcher_three_fast_one_slow", "published_messages/s",
                    "publish_to_all_three_fast_consumers_max",
                    {0.0, 0, 0}, {}, {}, {}};
  scenario.numbers["fast_consumers"] = 3;
  scenario.numbers["slow_consumers"] = 1;
  scenario.numbers["slow_queue_capacity"] = 1024;
  scenario.numbers["max_allowed_slowdown_basis_points"] = 2000;
  std::uint64_t max_slowdown_bp = 0;
  for (std::size_t round = 0; round < kRounds; ++round) {
    auto all_fast_warmup = run_dispatch_transfer(kWarmupMessages, false, false);
    auto warmup = run_dispatch_transfer(kWarmupMessages, false);
    auto all_fast = run_dispatch_transfer(kMeasuredMessages, false, false);
    auto measured = run_dispatch_transfer(kMeasuredMessages, true);
    const double all_fast_throughput =
        static_cast<double>(kMeasuredMessages) * 1000000000.0 /
        static_cast<double>(all_fast.elapsed_ns);
    const double measured_throughput =
        static_cast<double>(kMeasuredMessages) * 1000000000.0 /
        static_cast<double>(measured.elapsed_ns);
    const double slowdown =
        std::max(0.0, 1.0 - measured_throughput / all_fast_throughput);
    const auto slowdown_bp = static_cast<std::uint64_t>(std::llround(slowdown * 10000.0));
    if (slowdown > 0.2) {
      throw std::runtime_error("slow consumer reduced fast throughput by over 20%");
    }
    max_slowdown_bp = std::max(max_slowdown_bp, slowdown_bp);
    Round result = summarize_round(warmup.elapsed_ns, measured.elapsed_ns,
                                   std::move(measured.samples));
    result.numbers["all_fast_warmup_ns"] = all_fast_warmup.elapsed_ns;
    result.numbers["all_fast_elapsed_ns"] = all_fast.elapsed_ns;
    result.numbers["slowdown_basis_points"] = slowdown_bp;
    result.numbers["fast_delivered"] = measured.fast_delivered;
    result.numbers["slow_delivered_before_disconnect"] = measured.slow_delivered;
    result.numbers["slow_disconnected"] = measured.slow_disconnected;
    scenario.rounds.push_back(std::move(result));
  }
  scenario.numbers["max_observed_slowdown_basis_points"] = max_slowdown_bp;
  return scenario;
}

void write_journal(const fs::path& path, std::size_t count) {
  md::AsyncJournal journal(path, kJournalQueueCapacity);
  const auto deadline = std::chrono::steady_clock::now() + kOperationTimeout;
  for (std::size_t index = 0; index < count; ++index) {
    const auto event = make_trade(index + 1, static_cast<std::int64_t>(index + 1));
    while (!journal.append(event).has_value()) {
      if (journal.stats().failed) {
        throw std::runtime_error("journal preparation failed");
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        throw std::runtime_error("journal preparation deadline exceeded");
      }
      std::this_thread::yield();
    }
  }
  if (!journal.flush()) {
    throw std::runtime_error("journal preparation flush failed");
  }
  journal.close();
  const auto stats = journal.stats();
  if (stats.failed || stats.accepted != count || stats.written != count) {
    throw std::runtime_error("journal preparation statistics mismatch");
  }
}

struct ReplayObservation {
  std::uint64_t read_ns{0};
  std::uint64_t validation_ns{0};
  std::uint64_t hash{0};
};

ReplayObservation replay_checked(const fs::path& path, std::size_t count) {
  ReplayObservation result;
  const std::int64_t read_started = mono_ns();
  const auto replayed = md::AsyncJournal::replay(path);
  result.read_ns = static_cast<std::uint64_t>(mono_ns() - read_started);
  const std::int64_t validation_started = mono_ns();
  verify_replay(replayed, count);
  result.hash = replay_hash(replayed);
  result.validation_ns =
      static_cast<std::uint64_t>(mono_ns() - validation_started);
  if (result.read_ns == 0) {
    throw std::runtime_error("journal replay elapsed time is zero");
  }
  return result;
}

Scenario run_journal_replay() {
  Scenario scenario{"journal_replay", "records/s", "whole_replay_call",
                    {1000000.0, 0, 0}, {}, {}, {}};
  scenario.numbers["measured_records_per_replay"] = kMeasuredMessages;
  scenario.numbers["reads_per_round"] = 5;
  scenario.strings["latency_note"] =
      "One whole-replay latency sample per round; no synthetic per-record latency";
  std::optional<std::uint64_t> first_round_hash;
  for (std::size_t round = 0; round < kRounds; ++round) {
    TemporaryDirectory temporary;
    const auto warmup_path = temporary.path / "warmup.log";
    const auto measured_path = temporary.path / "measured.log";
    const std::int64_t warmup_prepare_started = mono_ns();
    write_journal(warmup_path, kWarmupMessages);
    const auto warmup_prepare_ns =
        static_cast<std::uint64_t>(mono_ns() - warmup_prepare_started);
    const auto warmup = replay_checked(warmup_path, kWarmupMessages);

    const std::int64_t prepare_started = mono_ns();
    write_journal(measured_path, kMeasuredMessages);
    const auto prepare_ns = static_cast<std::uint64_t>(mono_ns() - prepare_started);
    std::array<ReplayObservation, 5> reads;
    for (auto& read : reads) {
      read = replay_checked(measured_path, kMeasuredMessages);
      if (read.hash != reads[0].hash) {
        throw std::runtime_error("five journal replay hashes differ");
      }
    }
    if (first_round_hash.has_value() && reads[0].hash != *first_round_hash) {
      throw std::runtime_error("independent journal round hashes differ");
    }
    if (!first_round_hash.has_value()) {
      first_round_hash = reads[0].hash;
    }
    std::vector<std::uint64_t> latency{reads[0].read_ns};
    Round result = summarize_round(warmup.read_ns + warmup.validation_ns,
                                   reads[0].read_ns, std::move(latency));
    result.numbers["warmup_prepare_ns"] = warmup_prepare_ns;
    result.numbers["prepare_ns"] = prepare_ns;
    result.numbers["validation_ns"] = reads[0].validation_ns;
    result.numbers["verified_records"] = kMeasuredMessages;
    for (std::size_t index = 1; index < reads.size(); ++index) {
      result.numbers["verification_read_" + std::to_string(index + 1) + "_ns"] =
          reads[index].read_ns;
      result.numbers["verification_validation_" + std::to_string(index + 1) +
                     "_ns"] = reads[index].validation_ns;
    }
    result.strings["replay_hash"] = hash_string(reads[0].hash);
    scenario.rounds.push_back(std::move(result));
  }
  scenario.numbers["hash_consistent"] = 1;
  return scenario;
}

using ScenarioRunner = Scenario (*)();

struct ScenarioEntry {
  const char* name;
  ScenarioRunner runner;
};

constexpr std::array<ScenarioEntry, 6> kScenarios{{
    {"custom_decode", run_custom_decode},
    {"custom_tcp_one_consumer", run_custom_tcp_one_consumer},
    {"custom_tcp_kernel_latency", run_custom_tcp_kernel_latency},
    {"custom_tcp_journal", run_custom_tcp_journal},
    {"dispatcher_three_fast_one_slow", run_dispatcher_three_fast_one_slow},
    {"journal_replay", run_journal_replay},
}};

double median_double(std::vector<double> values) {
  std::sort(values.begin(), values.end());
  const std::size_t middle = values.size() / 2;
  if (values.size() % 2 != 0) {
    return values[middle];
  }
  return (values[middle - 1] + values[middle]) / 2.0;
}

std::uint64_t median_uint(std::vector<std::uint64_t> values) {
  std::sort(values.begin(), values.end());
  const std::size_t middle = values.size() / 2;
  if (values.size() % 2 != 0) {
    return values[middle];
  }
  return values[middle - 1] / 2 + values[middle] / 2 +
         (values[middle - 1] % 2 + values[middle] % 2) / 2;
}

void print_number_map(const std::map<std::string, std::uint64_t>& numbers,
                      bool& first) {
  for (const auto& [name, value] : numbers) {
    std::cout << (first ? "" : ",") << "\"" << json_escape(name) << "\":" << value;
    first = false;
  }
}

void print_string_map(const std::map<std::string, std::string>& strings,
                      bool& first) {
  for (const auto& [name, value] : strings) {
    std::cout << (first ? "" : ",") << "\"" << json_escape(name) << "\":\""
              << json_escape(value) << "\"";
    first = false;
  }
}

void print_scenario(const Scenario& scenario, bool& first_scenario) {
  std::vector<double> throughputs;
  std::vector<std::uint64_t> p50;
  std::vector<std::uint64_t> p99;
  std::vector<std::uint64_t> p999;
  for (const auto& round : scenario.rounds) {
    throughputs.push_back(round.throughput);
    p50.push_back(round.p50_ns);
    p99.push_back(round.p99_ns);
    p999.push_back(round.p999_ns);
  }
  const double median_throughput = median_double(throughputs);
  const std::uint64_t median_p50 = median_uint(p50);
  const std::uint64_t median_p99 = median_uint(p99);
  const std::uint64_t median_p999 = median_uint(p999);
  const bool target_met =
      median_throughput >= scenario.target.min_median_throughput &&
      (scenario.target.max_median_p99_ns == 0 ||
       median_p99 <= scenario.target.max_median_p99_ns) &&
      (scenario.target.max_median_p999_ns == 0 ||
       median_p999 <= scenario.target.max_median_p999_ns);

  std::cout << (first_scenario ? "" : ",") << "{\"name\":\""
            << json_escape(scenario.name) << "\",\"correctness\":true"
            << ",\"throughput_unit\":\"" << scenario.throughput_unit << "\""
            << ",\"latency_scope\":\"" << scenario.latency_scope << "\""
            << ",\"round_count\":" << scenario.rounds.size() << ",\"rounds\":[";
  for (std::size_t index = 0; index < scenario.rounds.size(); ++index) {
    const auto& round = scenario.rounds[index];
    std::cout << (index == 0 ? "" : ",") << "{\"round\":" << index + 1
              << ",\"warmup_messages\":" << kWarmupMessages
              << ",\"warmup_ns\":" << round.warmup_ns
              << ",\"measured_messages\":" << kMeasuredMessages
              << ",\"elapsed_ns\":" << round.elapsed_ns
              << ",\"throughput_per_s\":" << round.throughput
              << ",\"latency_samples\":" << round.latency_samples
              << ",\"p50_ns\":" << round.p50_ns << ",\"p99_ns\":" << round.p99_ns
              << ",\"p999_ns\":" << round.p999_ns;
    bool first = false;
    print_number_map(round.numbers, first);
    print_string_map(round.strings, first);
    std::cout << "}";
  }
  std::cout << "],\"median\":{\"throughput_per_s\":" << median_throughput
            << ",\"p50_ns\":" << median_p50 << ",\"p99_ns\":" << median_p99
            << ",\"p999_ns\":" << median_p999 << "}"
            << ",\"target\":{\"min_median_throughput_per_s\":"
            << scenario.target.min_median_throughput
            << ",\"max_median_p99_ns\":" << scenario.target.max_median_p99_ns
            << ",\"max_median_p999_ns\":" << scenario.target.max_median_p999_ns
            << "},\"target_met\":" << (target_met ? "true" : "false");
  bool first = false;
  print_number_map(scenario.numbers, first);
  print_string_map(scenario.strings, first);
  std::cout << "}";
  first_scenario = false;
}

void print_usage(const char* executable) {
  std::cout << "usage: " << executable
            << " [--build-mode Release|Debug|RelWithDebInfo|unknown]"
               " [--scenario NAME]\n";
  for (const auto& scenario : kScenarios) {
    std::cout << "  " << scenario.name << '\n';
  }
}

}  // namespace

int main(int argc, char** argv) {
  std::string build_mode = "unknown";
  std::string build_mode_source = "default_unknown";
  std::optional<std::string> selected;
  for (int index = 1; index < argc; ++index) {
    const std::string argument = argv[index];
    if (argument == "--help") {
      print_usage(argv[0]);
      return 0;
    }
    if ((argument == "--build-mode" || argument == "--scenario") &&
        index + 1 < argc) {
      const std::string value = argv[++index];
      if (argument == "--build-mode") {
        build_mode = value;
        build_mode_source = "command_line";
      } else {
        selected = value;
      }
      continue;
    }
    std::cerr << "invalid or incomplete argument: " << argument << '\n';
    print_usage(argv[0]);
    return 2;
  }
  if (selected.has_value() &&
      std::none_of(kScenarios.begin(), kScenarios.end(), [&](const auto& entry) {
        return selected == entry.name;
      })) {
    std::cerr << "unknown scenario: " << *selected << '\n';
    print_usage(argv[0]);
    return 2;
  }

  std::vector<Scenario> completed;
  std::vector<std::string> errors;
  for (const auto& entry : kScenarios) {
    if (selected.has_value() && *selected != entry.name) {
      continue;
    }
    try {
      completed.push_back(entry.runner());
    } catch (const std::exception& error) {
      errors.push_back(std::string(entry.name) + ": " + error.what());
      break;
    } catch (...) {
      errors.push_back(std::string(entry.name) + ": unknown exception");
      break;
    }
  }

  std::cout << std::setprecision(17);
  std::cout << "{\"schema\":\"project1.market-data.benchmark/v1\""
            << ",\"build_mode\":{\"reported\":\"" << json_escape(build_mode)
            << "\",\"source\":\"" << build_mode_source << "\""
            << ",\"compile_mode_intrinsically_knowable\":false}"
            << ",\"configuration\":{\"warmup_messages_per_round\":"
            << kWarmupMessages << ",\"measured_messages_per_round\":"
            << kMeasuredMessages << ",\"independent_rounds\":" << kRounds
            << ",\"percentile_method\":\"nearest_rank\"}"
            << ",\"correctness\":" << (errors.empty() ? "true" : "false")
            << ",\"performance_failure_changes_exit_code\":false"
            << ",\"errors\":[";
  for (std::size_t index = 0; index < errors.size(); ++index) {
    std::cout << (index == 0 ? "" : ",") << "\"" << json_escape(errors[index])
              << "\"";
  }
  std::cout << "],\"scenarios\":[";
  bool first_scenario = true;
  for (const auto& scenario : completed) {
    print_scenario(scenario, first_scenario);
  }
  std::cout << "]}\n";
  return errors.empty() ? 0 : 1;
}
