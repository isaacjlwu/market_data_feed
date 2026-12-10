#include "market/event.h"
#include "market/ingest/itch.h"
#include "market/ingest/raw_segment_sink.h"
#include "market/mmap_journal.h"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace {

namespace fs = std::filesystem;

std::uint64_t parse_u64(const char* text) {
  std::size_t consumed = 0;
  const auto value = std::stoull(text, &consumed, 0);
  if (text[consumed] != '\0') throw std::runtime_error("invalid number");
  return value;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 3 || argc > 5) {
    std::cerr << "usage: itch_journal <itch-file> <output-dir> [skip] [limit]\n";
    return 2;
  }

  try {
    const fs::path input_path = argv[1];
    const fs::path output_dir = argv[2];
    const std::uint64_t skip = argc >= 4 ? parse_u64(argv[3]) : 0;
    const std::uint64_t limit = argc >= 5 ? parse_u64(argv[4]) : 10000;

    const fs::path raw_dir = output_dir / "raw";
    const fs::path norm_dir = output_dir / "norm";
    fs::remove_all(output_dir);
    fs::create_directories(raw_dir);
    fs::create_directories(norm_dir);

    constexpr std::uint16_t kSourceId = 1;       // NASDAQ ITCH
    constexpr std::uint32_t kRawInstrument = 1;  // raw stream groups all ITCH messages

    md::ingest::RawSegmentSink raw(raw_dir, kSourceId, md::kMmapSegmentDefaultBytes,
                                   {kRawInstrument});
    if (!raw.ok()) {
      std::cerr << "failed to open raw mmap segments\n";
      return 3;
    }

    md::SegmentJournalOptions norm_options;
    norm_options.directory = norm_dir;
    norm_options.segment_bytes = md::kMmapSegmentDefaultBytes;
    norm_options.preload = true;
    md::SegmentJournalWriter normalized(norm_options, md::SegmentStreamKind::Normalized, 0, 0);
    if (!normalized.ok()) {
      std::cerr << "failed to open normalized mmap segments\n";
      return 4;
    }

    std::ifstream input(input_path, std::ios::binary);
    if (!input) {
      std::cerr << "failed to open " << input_path << '\n';
      return 5;
    }

    auto read_frame = [&](std::vector<std::uint8_t>& frame) -> bool {
      std::uint8_t length_bytes[2]{};
      if (!input.read(reinterpret_cast<char*>(length_bytes), 2)) return false;
      const std::size_t length =
          (static_cast<std::size_t>(length_bytes[0]) << 8) | length_bytes[1];
      frame.resize(2 + length);
      frame[0] = length_bytes[0];
      frame[1] = length_bytes[1];
      if (!input.read(reinterpret_cast<char*>(frame.data() + 2),
                      static_cast<std::streamsize>(length))) {
        return false;
      }
      return true;
    };

    std::uint64_t skipped = 0;
    std::uint64_t messages = 0;
    std::uint64_t events = 0;
    std::uint64_t errors = 0;
    bool capture = false;
    std::vector<std::uint8_t> current;

    md::ItchParser parser(
        [&](const md::ItchMessage& message) {
          if (!capture) {
            ++skipped;
            return;
          }
          md::MarketEvent base{};
          base.protocol = md::Protocol::Itch;
          base.kind = md::EventKind::InstrumentState;
          base.source_id = kSourceId;
          base.instrument_id = kRawInstrument;
          base.local_sequence = message.record_index;
          base.source_sequence = static_cast<std::int64_t>(message.record_index);
          base.exchange_time_ns = static_cast<std::int64_t>(message.timestamp);
          base.receive_time_ns = 0;
          if (!raw.record_wire(base, current.data(), current.size())) ++errors;
          ++messages;
        },
        [&](const md::MarketEvent& event) {
          if (!capture) return;
          md::MarketEvent normalized_event = event;
          normalized_event.source_id = kSourceId;
          if (!normalized.append_normalized(normalized_event)) ++errors;
          ++events;
        },
        [&](const md::ItchError&) {
          if (capture) ++errors;
        });

    for (std::uint64_t index = 0; index < skip; ++index) {
      if (!read_frame(current)) {
        std::cerr << "input ended before skip=" << skip << '\n';
        return 6;
      }
      capture = false;
      parser.feed(current.data(), current.size());
    }

    capture = true;
    for (std::uint64_t index = 0; index < limit; ++index) {
      if (!read_frame(current)) break;
      parser.feed(current.data(), current.size());
    }
    parser.finish();
    raw.close();
    normalized.flush();
    normalized.close();

    std::cout << "{\"ok\":true"
              << ",\"messages\":" << messages
              << ",\"events\":" << events
              << ",\"errors\":" << errors
              << ",\"raw_dir\":\"" << raw_dir.string() << "\""
              << ",\"norm_dir\":\"" << norm_dir.string() << "\"}\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "itch_journal: " << error.what() << '\n';
    return 2;
  }
}
