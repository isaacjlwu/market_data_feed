#include "market/distribution/legacy_dispatcher.h"
#include "market/storage/journal.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

namespace {

using md::AsyncJournal;
using md::Dispatcher;
using md::EventKind;
using md::MarketEvent;
namespace fs = std::filesystem;

#define CHECK_TRUE(expression)                                                \
  do {                                                                        \
    if (!(expression)) {                                                      \
      throw std::runtime_error(std::string(__FILE__) + ":" +                 \
                               std::to_string(__LINE__) +                     \
                               ": check failed: " #expression);               \
    }                                                                         \
  } while (false)

class TemporaryDirectory {
 public:
  explicit TemporaryDirectory(const std::string& name) {
    path = fs::temp_directory_path() /
           ("project1-pipeline-" + name + "-" + std::to_string(::getpid()));
    fs::remove_all(path);
    fs::create_directories(path);
  }
  ~TemporaryDirectory() {
    std::error_code ignored;
    fs::remove_all(path, ignored);
  }

  fs::path path;
};

MarketEvent event(std::uint64_t sequence, std::uint32_t instrument,
                  EventKind kind = EventKind::Quote) {
  MarketEvent value{};
  value.kind = kind;
  value.instrument_id = instrument;
  value.local_sequence = sequence;
  value.session_id = 0x12340000U + sequence;
  value.source_sequence = static_cast<std::int64_t>(9000 + sequence);
  value.session_state = kind == EventKind::Session
                            ? md::SessionState::Error
                            : md::SessionState::Streaming;
  value.last_price = static_cast<std::int64_t>(instrument * 100000 + sequence);
  value.trade_price = value.last_price;
  value.trade_quantity = static_cast<std::int64_t>(sequence * 10);
  value.bid_prices[0] = value.last_price - 1;
  value.ask_prices[0] = value.last_price + 1;
  return value;
}

void append(AsyncJournal& journal, const MarketEvent& value) {
  CHECK_TRUE(journal.append(value).has_value());
}

std::uint64_t hash_bytes(std::uint64_t hash, const void* data,
                         std::size_t size) {
  const auto* bytes = static_cast<const std::byte*>(data);
  for (std::size_t i = 0; i < size; ++i) {
    hash ^= std::to_integer<unsigned>(bytes[i]);
    hash *= 1099511628211ULL;
  }
  return hash;
}

std::uint64_t replay_hash(const md::ReplayResult& replay) {
  std::uint64_t hash = hash_bytes(1469598103934665603ULL,
                                  &replay.from_sequence,
                                  sizeof(replay.from_sequence));
  for (const auto& value : replay.events) {
    hash = hash_bytes(hash, &value, sizeof(value));
  }
  for (const auto& value : replay.latest_quotes) {
    hash = hash_bytes(hash, &value, sizeof(value));
  }
  return hash;
}

std::uint32_t load32le(const std::array<unsigned char, 32>& header,
                       std::size_t offset) {
  std::uint32_t value = 0;
  for (int i = 0; i < 4; ++i) {
    value |= static_cast<std::uint32_t>(header[offset + i]) << (i * 8);
  }
  return value;
}

void test_dispatcher_backpressure_and_filtering() {
  Dispatcher dispatcher;
  const auto strict = dispatcher.subscribe(
      {2, md::OverflowPolicy::DISCONNECT_SLOW, {}});
  const auto lossy = dispatcher.subscribe(
      {1, md::OverflowPolicy::DROP_WITH_REPORT, {}});
  const auto healthy = dispatcher.subscribe(
      {4, md::OverflowPolicy::DISCONNECT_SLOW, {}});
  const auto filtered = dispatcher.subscribe(
      {4, md::OverflowPolicy::DROP_WITH_REPORT, {7}});

  auto report = dispatcher.publish(event(1, 1));
  CHECK_TRUE(report.matched == 3 && report.delivered == 3);
  report = dispatcher.publish(event(2, 2));
  CHECK_TRUE(report.matched == 3 && report.delivered == 2);
  CHECK_TRUE(report.dropped == 1 && report.disconnected == 0);
  report = dispatcher.publish(event(3, 7));
  CHECK_TRUE(report.matched == 4 && report.delivered == 2);
  CHECK_TRUE(report.dropped == 2 && report.disconnected == 1);

  const auto strict_stats = dispatcher.stats(strict);
  CHECK_TRUE(!strict_stats.active && strict_stats.pending == 2);
  CHECK_TRUE(strict_stats.delivered == 2 && strict_stats.dropped == 1);
  CHECK_TRUE(strict_stats.disconnected == 1);
  CHECK_TRUE(dispatcher.is_active(lossy));
  CHECK_TRUE(dispatcher.stats(lossy).dropped == 2);
  CHECK_TRUE(dispatcher.is_active(healthy));
  CHECK_TRUE(dispatcher.stats(healthy).pending == 3);
  CHECK_TRUE(dispatcher.stats(filtered).pending == 1);

  const auto controls = dispatcher.take_control_events();
  CHECK_TRUE(controls.size() == 2);
  CHECK_TRUE(controls[0].subscriber_id == lossy);
  CHECK_TRUE(controls[0].result == md::ControlResult::DROP_WITH_REPORT);
  CHECK_TRUE(controls[0].local_sequence == 3);
  CHECK_TRUE(controls[0].dropped_total == 2);
  CHECK_TRUE(controls[1].subscriber_id == strict);
  CHECK_TRUE(controls[1].result == md::ControlResult::DISCONNECT_SLOW);
  CHECK_TRUE(dispatcher.take_control_events().empty());

  std::vector<MarketEvent> drained;
  CHECK_TRUE(dispatcher.drain_for_consumer(strict, drained, 8) == 2);
  CHECK_TRUE(drained[0].local_sequence == 1);
  CHECK_TRUE(drained[1].local_sequence == 2);
  CHECK_TRUE(dispatcher.stats(strict).drained == 2);

  report = dispatcher.publish(event(4, 1));
  CHECK_TRUE(report.matched == 2 && report.delivered == 1);
  CHECK_TRUE(report.dropped == 1 && report.disconnected == 0);
  CHECK_TRUE(!dispatcher.is_active(strict));
  const auto later_controls = dispatcher.take_control_events();
  CHECK_TRUE(later_controls.size() == 1);
  CHECK_TRUE(later_controls[0].subscriber_id == lossy);

  CHECK_TRUE(dispatcher.drain_for_consumer(healthy, drained, 2) == 2);
  CHECK_TRUE(drained[0].local_sequence == 1);
  CHECK_TRUE(drained[1].local_sequence == 2);
  CHECK_TRUE(dispatcher.drain_for_consumer(healthy, drained, 2) == 2);
  CHECK_TRUE(drained[0].local_sequence == 3);
  CHECK_TRUE(drained[1].local_sequence == 4);

  MarketEvent one{};
  CHECK_TRUE(dispatcher.drain_one(filtered, one));
  CHECK_TRUE(one.local_sequence == 3 && one.instrument_id == 7);
  CHECK_TRUE(!dispatcher.drain_one(filtered, one));
  CHECK_TRUE(dispatcher.drain_one(lossy, one));
  CHECK_TRUE(one.local_sequence == 1);
  CHECK_TRUE(dispatcher.stats(lossy).active);
}

void test_journal_integrity_and_bounded_queue() {
  TemporaryDirectory temporary("integrity");
  const auto path = temporary.path / "market.log";
  constexpr std::size_t count = 150;
  const std::size_t record_size = md::kJournalHeaderSize + sizeof(MarketEvent);
  {
    AsyncJournal journal(path, 512);
    for (std::size_t i = 1; i <= count; ++i) {
      const auto kind = i % 17 == 0 ? EventKind::Session
                                    : (i % 3 == 0 ? EventKind::Trade
                                                  : EventKind::Quote);
      append(journal, event(i, static_cast<std::uint32_t>(i % 5 + 1), kind));
    }
    CHECK_TRUE(journal.last_local_sequence() == count);
    CHECK_TRUE(journal.flush());
    CHECK_TRUE(journal.stats().checkpoints == 0);
    CHECK_TRUE(journal.checkpoint());
    CHECK_TRUE(journal.stats().checkpoints == 1);
    journal.close();
    CHECK_TRUE(journal.stats().closed);
    CHECK_TRUE(journal.stats().accepted == count);
    CHECK_TRUE(journal.stats().written == count);
    CHECK_TRUE(journal.stats().dropped == 0);
    CHECK_TRUE(journal.stats().batches > 0);
    CHECK_TRUE(!journal.append(event(999, 1)).has_value());
    CHECK_TRUE(!journal.checkpoint());
  }
  CHECK_TRUE(fs::file_size(path) == count * record_size);

  std::ifstream input(path, std::ios::binary);
  std::array<unsigned char, 32> header{};
  input.read(reinterpret_cast<char*>(header.data()), header.size());
  CHECK_TRUE(input.gcount() == static_cast<std::streamsize>(header.size()));
  CHECK_TRUE(std::memcmp(header.data(), "MDJ1", 4) == 0);
  CHECK_TRUE(header[4] == 1 && header[5] == 0);
  CHECK_TRUE(header[6] == md::kJournalHeaderSize && header[7] == 0);
  CHECK_TRUE(load32le(header, 8) == sizeof(MarketEvent));
  CHECK_TRUE(load32le(header, 12) == record_size);
  input.close();

  const auto recovery = AsyncJournal::recover(path);
  CHECK_TRUE(recovery.status == md::RecoveryStatus::Ok);
  CHECK_TRUE(recovery.records == count && recovery.last_local_sequence == count);
  const auto replayed = AsyncJournal::replay(path);
  CHECK_TRUE(replayed.events.size() == count);
  for (std::size_t i = 0; i < count; ++i) {
    CHECK_TRUE(replayed.events[i].local_sequence == i + 1);
    CHECK_TRUE(replayed.events[i].record_index == i);
    CHECK_TRUE(replayed.events[i].record_offset == i * record_size);
    CHECK_TRUE(replayed.events[i].session_id == 0x12340000U + i + 1);
  }
  const auto session = std::find_if(replayed.events.begin(), replayed.events.end(),
                                    [](const MarketEvent& value) {
                                      return value.kind == EventKind::Session;
                                    });
  CHECK_TRUE(session != replayed.events.end());
  CHECK_TRUE(session->session_state == md::SessionState::Error);
  CHECK_TRUE(session->source_sequence ==
             static_cast<std::int64_t>(9000 + session->local_sequence));

  {
    AsyncJournal reopened(path, 16);
    const auto sequence = reopened.append(event(1, 2));
    CHECK_TRUE(sequence.has_value() && *sequence == count + 1);
    reopened.close();
  }
  CHECK_TRUE(AsyncJournal::replay(path).events.size() == count + 1);

  const auto bounded_path = temporary.path / "bounded.log";
  AsyncJournal bounded(bounded_path, 1);
  bool observed_backpressure = false;
  for (int i = 0; i < 10000; ++i) {
    if (!bounded.append(event(i + 1, 1)).has_value()) {
      observed_backpressure = true;
      break;
    }
  }
  CHECK_TRUE(observed_backpressure);
  bounded.close();
  const auto bounded_stats = bounded.stats();
  CHECK_TRUE(bounded_stats.dropped > 0);
  CHECK_TRUE(bounded_stats.accepted == bounded_stats.written);
  CHECK_TRUE(AsyncJournal::recover(bounded_path).records ==
             bounded_stats.accepted);

  const std::string crc_input = "123456789";
  const std::span<const std::byte> crc_bytes(
      reinterpret_cast<const std::byte*>(crc_input.data()), crc_input.size());
  CHECK_TRUE(md::crc32(crc_bytes) == 0xcbf43926U);
}

void test_truncated_tail_and_middle_crc_recovery() {
  TemporaryDirectory temporary("recovery");
  const auto path = temporary.path / "market.log";
  const std::size_t record_size = md::kJournalHeaderSize + sizeof(MarketEvent);
  {
    AsyncJournal journal(path, 32);
    for (int i = 1; i <= 8; ++i) {
      append(journal, event(i, 1));
    }
    journal.close();
  }
  fs::resize_file(path, 8 * record_size - 3);
  const auto truncated_replay = AsyncJournal::replay(path);
  CHECK_TRUE(truncated_replay.recovery.status ==
             md::RecoveryStatus::IncompleteTail);
  CHECK_TRUE(truncated_replay.events.size() == 7);
  CHECK_TRUE(truncated_replay.recovery.valid_bytes == 7 * record_size);
  const auto truncated = AsyncJournal::recover(path);
  CHECK_TRUE(truncated.status == md::RecoveryStatus::IncompleteTail);
  CHECK_TRUE(truncated.repaired && truncated.records == 7);
  CHECK_TRUE(fs::file_size(path) == 7 * record_size);
  CHECK_TRUE(AsyncJournal::recover(path).status == md::RecoveryStatus::Ok);

  {
    AsyncJournal journal(path, 32);
    for (int i = 8; i <= 12; ++i) {
      append(journal, event(i, 1));
    }
    journal.close();
  }
  const std::uint64_t corrupt_offset = 5 * record_size +
                                       md::kJournalHeaderSize + 7;
  {
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    file.seekg(static_cast<std::streamoff>(corrupt_offset));
    char value = 0;
    file.read(&value, 1);
    CHECK_TRUE(file.gcount() == 1);
    value ^= 0x5a;
    file.seekp(static_cast<std::streamoff>(corrupt_offset));
    file.write(&value, 1);
    CHECK_TRUE(file.good());
  }
  const auto corrupt_replay = AsyncJournal::replay(path);
  CHECK_TRUE(corrupt_replay.recovery.status ==
             md::RecoveryStatus::CorruptRecord);
  CHECK_TRUE(corrupt_replay.recovery.fault_offset == 5 * record_size);
  CHECK_TRUE(corrupt_replay.events.size() == 5);
  const auto corrupt = AsyncJournal::recover(path);
  CHECK_TRUE(corrupt.status == md::RecoveryStatus::CorruptRecord);
  CHECK_TRUE(corrupt.repaired && corrupt.records == 5);
  CHECK_TRUE(corrupt.last_local_sequence == 5);
  CHECK_TRUE(fs::file_size(path) == 5 * record_size);
  {
    AsyncJournal journal(path, 4);
    const auto sequence = journal.append(event(100, 1));
    CHECK_TRUE(sequence.has_value() && *sequence == 6);
    journal.close();
  }
  CHECK_TRUE(AsyncJournal::replay(path).events.size() == 6);
}

void test_parallel_replay_corruption_and_ranges() {
  TemporaryDirectory temporary("parallel-recovery");
  const auto path = temporary.path / "market.log";
  constexpr std::size_t count = 5000;
  constexpr std::size_t corrupt_record = 4321;
  const std::size_t record_size = md::kJournalHeaderSize + sizeof(MarketEvent);
  {
    AsyncJournal journal(path, count);
    for (std::size_t i = 1; i <= count; ++i) {
      append(journal, event(i, static_cast<std::uint32_t>(i % 7 + 1)));
    }
    journal.close();
  }
  const auto complete = AsyncJournal::replay(path);
  CHECK_TRUE(complete.events.size() == count);
  CHECK_TRUE(complete.events.back().local_sequence == count);
  const auto range = AsyncJournal::replay(path, count - 2);
  CHECK_TRUE(range.events.size() == 3);
  CHECK_TRUE(range.events.front().local_sequence == count - 2);

  const std::uint64_t offset = corrupt_record * record_size +
                               md::kJournalHeaderSize + 11;
  {
    std::fstream file(path, std::ios::in | std::ios::out | std::ios::binary);
    file.seekg(static_cast<std::streamoff>(offset));
    char value = 0;
    file.read(&value, 1);
    CHECK_TRUE(file.gcount() == 1);
    value ^= 0x33;
    file.seekp(static_cast<std::streamoff>(offset));
    file.write(&value, 1);
    CHECK_TRUE(file.good());
  }
  const auto corrupt = AsyncJournal::replay(path);
  CHECK_TRUE(corrupt.recovery.status == md::RecoveryStatus::CorruptRecord);
  CHECK_TRUE(corrupt.recovery.fault_offset == corrupt_record * record_size);
  CHECK_TRUE(corrupt.events.size() == corrupt_record);
  CHECK_TRUE(corrupt.recovery.records == corrupt_record);
  CHECK_TRUE(corrupt.recovery.last_local_sequence == corrupt_record);
}

void test_snapshot_and_deterministic_replay() {
  TemporaryDirectory temporary("snapshot");
  const auto journal_path = temporary.path / "market.log";
  const auto snapshot_path = temporary.path / "market.snapshot";
  {
    AsyncJournal journal(journal_path, 128);
    for (int i = 1; i <= 30; ++i) {
      append(journal, event(i, i % 4 + 1,
                            i % 5 == 0 ? EventKind::Trade : EventKind::Quote));
    }
    CHECK_TRUE(journal.checkpoint());
    const auto snapshot = journal.write_snapshot(snapshot_path);
    CHECK_TRUE(snapshot.last_local_sequence == 30);
    CHECK_TRUE(journal.stats().checkpoints == 1);
    for (int i = 31; i <= 60; ++i) {
      append(journal, event(i, i % 4 + 1,
                            i % 6 == 0 ? EventKind::Session
                                       : EventKind::Quote));
    }
    journal.close();
  }

  const auto snapshot = AsyncJournal::load_snapshot(snapshot_path);
  CHECK_TRUE(snapshot.last_local_sequence == 30);
  CHECK_TRUE(!snapshot.latest_quotes.empty());
  CHECK_TRUE(std::is_sorted(snapshot.latest_quotes.begin(),
                            snapshot.latest_quotes.end(),
                            [](const MarketEvent& left, const MarketEvent& right) {
                              return left.instrument_id < right.instrument_id;
                            }));
  for (const auto& quote : snapshot.latest_quotes) {
    CHECK_TRUE(quote.kind == EventKind::Quote);
    CHECK_TRUE(quote.local_sequence <= 30);
  }

  const auto full = AsyncJournal::replay(journal_path);
  const auto resumed = AsyncJournal::replay(journal_path, 0, &snapshot);
  CHECK_TRUE(full.events.size() == 60);
  CHECK_TRUE(resumed.from_sequence == 31 && resumed.events.size() == 30);
  CHECK_TRUE(resumed.events.front().local_sequence == 31);
  CHECK_TRUE(resumed.latest_quotes.size() == full.latest_quotes.size());
  for (std::size_t i = 0; i < full.latest_quotes.size(); ++i) {
    CHECK_TRUE(std::memcmp(&full.latest_quotes[i], &resumed.latest_quotes[i],
                           sizeof(MarketEvent)) == 0);
  }

  const auto full_hash = replay_hash(full);
  const auto resumed_hash = replay_hash(resumed);
  for (int i = 0; i < 5; ++i) {
    CHECK_TRUE(replay_hash(AsyncJournal::replay(journal_path)) == full_hash);
    CHECK_TRUE(replay_hash(AsyncJournal::replay(journal_path, 0, &snapshot)) ==
               resumed_hash);
  }
  const auto from_sequence = AsyncJournal::replay(journal_path, 55);
  CHECK_TRUE(from_sequence.from_sequence == 55);
  CHECK_TRUE(from_sequence.events.size() == 6);
  CHECK_TRUE(from_sequence.events.front().local_sequence == 55);
  bool overlap_rejected = false;
  try {
    static_cast<void>(AsyncJournal::replay(journal_path, 30, &snapshot));
  } catch (const std::invalid_argument&) {
    overlap_rejected = true;
  }
  CHECK_TRUE(overlap_rejected);

  {
    AsyncJournal journal(journal_path, 8);
    append(journal, event(1, 1));
    const auto replacement = journal.write_snapshot(snapshot_path);
    CHECK_TRUE(replacement.last_local_sequence == 61);
    journal.close();
  }
  const auto replacement = AsyncJournal::load_snapshot(snapshot_path);
  CHECK_TRUE(replacement.last_local_sequence == 61);
  const auto after_replacement =
      AsyncJournal::replay(journal_path, 0, &replacement);
  CHECK_TRUE(after_replacement.from_sequence == 62);
  CHECK_TRUE(after_replacement.events.empty());
  CHECK_TRUE(after_replacement.latest_quotes.size() == full.latest_quotes.size());
  for (const auto& entry : fs::directory_iterator(temporary.path)) {
    CHECK_TRUE(entry.path().filename().string().find(".tmp.") ==
               std::string::npos);
  }
}

}  // namespace

int main() {
  const std::vector<std::pair<std::string, std::function<void()>>> tests{
      {"dispatcher backpressure and filtering",
       test_dispatcher_backpressure_and_filtering},
      {"journal integrity and bounded queue",
       test_journal_integrity_and_bounded_queue},
      {"truncated tail and middle CRC recovery",
       test_truncated_tail_and_middle_crc_recovery},
      {"parallel replay corruption and ranges",
       test_parallel_replay_corruption_and_ranges},
      {"snapshot and deterministic replay",
       test_snapshot_and_deterministic_replay},
  };
  try {
    for (const auto& [name, test] : tests) {
      test();
      std::cout << "PASS: " << name << '\n';
    }
  } catch (const std::exception& error) {
    std::cerr << "FAIL: " << error.what() << '\n';
    return 1;
  }
  std::cout << "All pipeline tests passed\n";
  return 0;
}
