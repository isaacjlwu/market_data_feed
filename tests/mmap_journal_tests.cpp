#include "market/mmap_journal.h"
#include "market/ingest/custom_protocol.h"
#include "market/ingest/raw_segment_sink.h"

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

#define CHECK_TRUE(expression)                                                   \
  do {                                                                           \
    if (!(expression)) {                                                         \
      throw std::runtime_error(std::string(__FILE__) + ":" +                   \
                               std::to_string(__LINE__) +                        \
                               ": check failed: " #expression);                  \
    }                                                                            \
  } while (false)

std::filesystem::path make_directory() {
  const auto path = std::filesystem::temp_directory_path() /
                    ("md_mmap_journal_" + std::to_string(::getpid()));
  std::filesystem::remove_all(path);
  std::filesystem::create_directories(path);
  return path;
}

std::vector<std::uint8_t> payload(std::size_t size, std::uint8_t seed) {
  std::vector<std::uint8_t> bytes(size);
  for (std::size_t index = 0; index < size; ++index) {
    bytes[index] = static_cast<std::uint8_t>(seed + index);
  }
  return bytes;
}

md::RawFrameView raw_frame(std::uint32_t instrument, std::int64_t sequence,
                           const std::vector<std::uint8_t>& bytes) {
  md::RawFrameView frame;
  frame.source_id = 7;
  frame.instrument_id = instrument;
  frame.protocol = md::Protocol::Custom;
  frame.capture_kind = md::SegmentCaptureKind::WireBytes;
  frame.source_sequence = sequence;
  frame.exchange_time_ns = 1000 + sequence;
  frame.receive_time_ns = 2000 + sequence;
  frame.payload = std::span<const std::uint8_t>(bytes.data(), bytes.size());
  return frame;
}

namespace fs = std::filesystem;

void write_read_round_trip() {
  const auto directory = make_directory();
  md::SegmentJournalOptions options;
  options.directory = directory;
  options.segment_bytes = md::kMmapSegmentMinBytes;
  options.preload = false;

  auto bytes = payload(128, 3);
  {
    md::SegmentJournalWriter writer(options, md::SegmentStreamKind::Raw, 7, 42);
    CHECK_TRUE(writer.ok());
    for (std::int64_t sequence = 1; sequence <= 3; ++sequence) {
      CHECK_TRUE(writer.append(raw_frame(42, sequence, bytes)));
    }
    CHECK_TRUE(writer.frames() == 3);
    CHECK_TRUE(writer.flush());
  }

  const auto files = md::list_segment_files(directory, md::SegmentStreamKind::Raw);
  CHECK_TRUE(files.size() == 1);
  CHECK_TRUE(files[0].filename().string() == "raw_0007_0000002a_00000001.journal");

  md::SegmentReader reader(files[0]);
  CHECK_TRUE(reader.ok());
  for (std::int64_t sequence = 1; sequence <= 3; ++sequence) {
    auto result = reader.next();
    CHECK_TRUE(result.status == md::SegmentReadStatus::Ok);
    CHECK_TRUE(result.frame.header.stream_sequence ==
               static_cast<std::uint64_t>(sequence));
    CHECK_TRUE(result.frame.header.instrument_id == 42);
    CHECK_TRUE(result.frame.header.source_id == 7);
    CHECK_TRUE(result.frame.header.capture_kind ==
               static_cast<std::uint8_t>(md::SegmentCaptureKind::WireBytes));
    CHECK_TRUE(result.frame.payload == bytes);
  }
  CHECK_TRUE(reader.next().status == md::SegmentReadStatus::End);
  std::filesystem::remove_all(directory);
}

void rotation_and_preload() {
  const auto directory = make_directory();
  md::SegmentJournalOptions options;
  options.directory = directory;
  options.segment_bytes = md::kMmapSegmentMinBytes;
  options.preload = true;

  const auto large = payload(1024 * 1024, 11);
  {
    md::SegmentJournalWriter writer(options, md::SegmentStreamKind::Raw, 1, 9);
    CHECK_TRUE(writer.ok());
    CHECK_TRUE(writer.append(raw_frame(9, 1, large)));
    // The next segment is mmap'ed by a background task.
    bool saw_preopen = false;
    for (int attempt = 0; attempt < 200 && !saw_preopen; ++attempt) {
      for (const auto& file : md::list_segment_files(directory, md::SegmentStreamKind::Raw)) {
        md::SegmentReader probe(file);
        if (probe.ok() && probe.header().segment_sequence == 2 &&
            probe.header().status ==
                static_cast<std::uint32_t>(md::SegmentStatus::PreOpen)) {
          saw_preopen = true;
        }
      }
      if (!saw_preopen) std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    CHECK_TRUE(saw_preopen);
    CHECK_TRUE(writer.append(raw_frame(9, 2, large)));
    CHECK_TRUE(writer.append(raw_frame(9, 3, large)));
    CHECK_TRUE(writer.segments() >= 2);
  }

  md::SegmentStreamReader stream(directory, md::SegmentStreamKind::Raw);
  CHECK_TRUE(stream.ok());
  std::vector<std::uint64_t> sequences;
  for (;;) {
    auto result = stream.next();
    if (result.status != md::SegmentReadStatus::Ok) break;
    sequences.push_back(result.frame.header.stream_sequence);
  }
  CHECK_TRUE(sequences.size() == 3);
  CHECK_TRUE(sequences[0] == 1 && sequences[1] == 2 && sequences[2] == 3);
  std::filesystem::remove_all(directory);
}

void normalized_round_trip() {
  const auto directory = make_directory();
  md::SegmentJournalOptions options;
  options.directory = directory;
  options.segment_bytes = md::kMmapSegmentMinBytes;
  options.preload = false;

  md::MarketEvent event{};
  event.protocol = md::Protocol::Ctp;
  event.kind = md::EventKind::Quote;
  event.source_id = 3;
  event.instrument_id = 1001;
  event.local_sequence = 17;
  event.source_sequence = 99;
  event.exchange_time_ns = 123456;
  event.receive_time_ns = 654321;
  event.last_price = 1050;
  event.bid_prices[0] = 1049;
  event.ask_prices[0] = 1051;

  {
    md::SegmentJournalWriter writer(options, md::SegmentStreamKind::Normalized, 0, 0);
    CHECK_TRUE(writer.ok());
    CHECK_TRUE(writer.append_normalized(event));
  }

  md::SegmentStreamReader stream(directory, md::SegmentStreamKind::Normalized);
  auto result = stream.next();
  CHECK_TRUE(result.status == md::SegmentReadStatus::Ok);
  CHECK_TRUE(result.frame.header.capture_kind ==
             static_cast<std::uint8_t>(md::SegmentCaptureKind::Normalized));
  CHECK_TRUE(result.frame.payload.size() == sizeof(md::MarketEvent));
  md::MarketEvent decoded{};
  std::memcpy(&decoded, result.frame.payload.data(), sizeof(decoded));
  CHECK_TRUE(decoded.instrument_id == event.instrument_id);
  CHECK_TRUE(decoded.local_sequence == event.local_sequence);
  CHECK_TRUE(decoded.bid_prices[0] == event.bid_prices[0]);
  CHECK_TRUE(decoded.ask_prices[0] == event.ask_prices[0]);
  std::filesystem::remove_all(directory);
}

void corruption_is_reported() {
  const auto directory = make_directory();
  md::SegmentJournalOptions options;
  options.directory = directory;
  options.segment_bytes = md::kMmapSegmentMinBytes;
  options.preload = false;

  const auto bytes = payload(64, 1);
  {
    md::SegmentJournalWriter writer(options, md::SegmentStreamKind::Raw, 1, 2);
    CHECK_TRUE(writer.append(raw_frame(2, 1, bytes)));
  }
  const auto files = md::list_segment_files(directory, md::SegmentStreamKind::Raw);
  CHECK_TRUE(files.size() == 1);

  const int fd = ::open(files[0].c_str(), O_RDWR | O_CLOEXEC);
  CHECK_TRUE(fd >= 0);
  const off_t offset = static_cast<off_t>(sizeof(md::SegmentHeader) +
                                          sizeof(md::SegmentFrameHeader) + 4);
  std::uint8_t broken = 0xFF;
  CHECK_TRUE(::pwrite(fd, &broken, 1, offset) == 1);
  ::close(fd);

  md::SegmentReader reader(files[0]);
  const auto result = reader.next();
  CHECK_TRUE(result.status == md::SegmentReadStatus::Corrupt);
  std::filesystem::remove_all(directory);
}

void wire_bytes_capture() {
  const auto directory = make_directory();
  md::MarketEvent event{};
  event.protocol = md::Protocol::Custom;
  event.kind = md::EventKind::Quote;
  event.source_id = 7;
  event.instrument_id = 42;
  event.price_scale = 10000;
  event.quantity_scale = 1;
  event.amount_scale = 100;
  event.depth = 1;
  event.bid_prices[0] = 100;
  event.bid_quantities[0] = 2;
  event.ask_prices[0] = 101;
  event.ask_quantities[0] = 3;

  md::custom::CustomEncoder encoder(1, 1);
  const auto bytes = encoder.encode_snapshot(event);
  md::ingest::RawSegmentSink sink(directory, 7, md::kMmapSegmentMinBytes, {42});
  CHECK_TRUE(sink.ok());

  md::custom::CustomDecoder decoder(1);
  std::size_t wire_calls = 0;
  decoder.set_wire_bytes_callback(
      [&](const std::uint8_t* data, std::size_t size,
          const md::custom::DecodedFrame& decoded) {
        ++wire_calls;
        CHECK_TRUE(sink.record(decoded.frame.event, md::SegmentCaptureKind::WireBytes,
                               data, size));
      });
  std::size_t decoded_calls = 0;
  decoder.feed(bytes.data(), bytes.size(), [&](const md::custom::DecodedFrame& frame) {
    ++decoded_calls;
    CHECK_TRUE(frame.status == md::custom::DecodeStatus::Ok);
  });
  CHECK_TRUE(decoded_calls == 1);
  CHECK_TRUE(wire_calls == 1);
  sink.close();

  const auto files = md::list_segment_files(directory, md::SegmentStreamKind::Raw);
  bool found = false;
  for (const auto& file : files) {
    md::SegmentReader reader(file);
    if (!reader.ok() || reader.header().instrument_id != 42) continue;
    found = true;
    auto result = reader.next();
    CHECK_TRUE(result.status == md::SegmentReadStatus::Ok);
    CHECK_TRUE(result.frame.header.capture_kind ==
               static_cast<std::uint8_t>(md::SegmentCaptureKind::WireBytes));
    CHECK_TRUE(result.frame.payload == bytes);
    break;
  }
  CHECK_TRUE(found);
  if (std::getenv("MD_MMAP_KEEP") == nullptr) {
    std::filesystem::remove_all(directory);
  } else {
    std::cout << "raw_dir=" << directory << '\n';
  }
}

}  // namespace

int main() {
  try {
    write_read_round_trip();
    rotation_and_preload();
    normalized_round_trip();
    corruption_is_reported();
    wire_bytes_capture();
    std::cout << "mmap_journal_tests: PASS\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "mmap_journal_tests: FAIL: " << error.what() << '\n';
    return 1;
  }
}
