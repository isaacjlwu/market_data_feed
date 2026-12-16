// md_replay: read SegmentJournal (Raw stream) and replay NormalizedTick to SHM.
// Usage: md_replay <journal_dir> --rate 1000 [--count 10000] [--loop] [--cpu 2]
// journal_dir: directory containing SegmentStreamKind::Raw segment files.
//              Falls back to synthetic ticks if no segment files found.
//
// Build:  cmake_minimum_required etc... or g++ -std=c++20 -O2 -I... -L... md_replay.cpp -o md_replay
// Simpler standalone: g++ -std=c++20 -O2 -Imarket_data_feed/include md_replay.cpp shm_spsc_impl.cpp -o md_replay

#include "market/live/protocol.h"
#include "market/mmap_journal.h"

#include <ThostFtdcUserApiStruct.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

// ---------------------------------------------------------------------------
// Minimal ShmWriter that writes NormalizedTick to /dev/shm/quant_live_ticks_v1.
// We inline enough of shm_spsc.h to avoid linking the whole market_data_feed lib.
// ---------------------------------------------------------------------------

#include <fcntl.h>
#include <mutex>
#include <new>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace shm_impl {

struct alignas(64) Header {
  char magic[8]{};
  std::uint32_t version{0};
  std::uint32_t header_bytes{0};
  std::uint64_t mapping_bytes{0};
  std::uint64_t record_bytes{0};
  std::uint64_t capacity{0};
  std::uint32_t ready{0};
  std::uint32_t reserved{0};
  std::uint8_t padding[24]{};
  alignas(64) std::atomic<std::uint64_t> head{0};
  alignas(64) std::atomic<std::uint64_t> tail{0};
};

static_assert(sizeof(Header) == 256);

template <typename T>
struct alignas(64) Slot {
  alignas(64) T value;
};

template <typename T>
class ShmWriter {
 public:
  ShmWriter(const std::string& name, std::size_t capacity) : name_(name) {
    if (capacity == 0 || (capacity & (capacity - 1)) != 0)
      throw std::runtime_error("capacity must be power of two");
    const std::size_t record_bytes = sizeof(T);                // shm_spsc.h writer uses sizeof(T)
    const std::size_t slot_bytes = sizeof(Slot<T>);             // mmap size includes cache-line padding
    bytes_ = sizeof(Header) + slot_bytes * capacity;
    ::shm_unlink(name.c_str());
    fd_ = ::shm_open(name.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd_ < 0) throw error("shm_open(create)");
    if (::ftruncate(fd_, static_cast<off_t>(bytes_)) != 0) throw error("ftruncate");
    base_ = static_cast<std::uint8_t*>(
        ::mmap(nullptr, bytes_, PROT_READ | PROT_WRITE, MAP_SHARED, fd_, 0));
    if (base_ == MAP_FAILED) throw error("mmap");
    auto* h = header();
    std::memcpy(h->magic, "QLJRN001", 8);
    h->version = 1;
    h->header_bytes = sizeof(Header);
    h->mapping_bytes = bytes_;                                  // = sizeof(Header) + sizeof(Slot<T>)*capacity
    h->record_bytes = record_bytes;                            // = sizeof(T)
    h->capacity = capacity;
    // Publish with release so readers see the layout atomically.
    std::atomic_ref<std::uint32_t>(h->ready).store(1, std::memory_order_release);
    h->head.store(0, std::memory_order_release);
    h->tail.store(0, std::memory_order_release);
  }

  ~ShmWriter() {
    if (base_ != nullptr) { ::munmap(base_, bytes_); }
    if (fd_ >= 0) { ::close(fd_); fd_ = -1; }
  }

  bool try_push(const T& value) {
    auto* h = header();
    const std::uint64_t head = h->head.load(std::memory_order_relaxed);
    const std::uint64_t tail = h->tail.load(std::memory_order_acquire);
    if (head - tail >= h->capacity) return false;
    slots()[head & (h->capacity - 1)].value = value;
    h->head.store(head + 1, std::memory_order_release);
    return true;
  }

 private:
  Header* header() { return reinterpret_cast<Header*>(base_); }
  Slot<T>* slots() { return reinterpret_cast<Slot<T>*>(base_ + sizeof(Header)); }

  std::runtime_error error(const char* op) {
    return std::runtime_error(std::string(op) + " " + name_ + ": " + std::strerror(errno));
  }

  std::string name_;
  int fd_{-1};
  std::uint8_t* base_{nullptr};
  std::size_t bytes_{0};
};

}  // namespace shm_impl

// ---------------------------------------------------------------------------

std::int64_t monotonic_now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

void copy_text(char* dst, std::size_t dst_size, std::string_view src) {
  std::memset(dst, 0, dst_size);
  if (src.size() >= dst_size) std::memcpy(dst, src.data(), dst_size - 1);
  else std::memcpy(dst, src.data(), src.size());
}

std::string_view ctp_text(const char* value, std::size_t capacity) {
  std::size_t size = 0;
  while (size < capacity && value[size] != '\0') ++size;
  return std::string_view(value, size);
}

// Mirrors openctp_md.cpp::exchange_time_ns: ActionDay/TradingDay + UpdateTime +
// UpdateMillisec -> epoch ns (China Standard Time, UTC+8).
std::int64_t ctp_exchange_time_ns(const CThostFtdcDepthMarketDataField& field) {
  auto parse_digits = [](std::string_view text, int& out) {
    if (text.empty()) return false;
    int value = 0;
    for (char ch : text) {
      if (ch < '0' || ch > '9') return false;
      value = value * 10 + (ch - '0');
    }
    out = value;
    return true;
  };
  std::string_view date = ctp_text(field.ActionDay, sizeof(field.ActionDay));
  if (date.size() != 8) date = ctp_text(field.TradingDay, sizeof(field.TradingDay));
  const std::string_view time = ctp_text(field.UpdateTime, sizeof(field.UpdateTime));
  if (date.size() != 8 || time.size() != 8 || time[2] != ':' || time[5] != ':') return 0;
  int year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0;
  if (!parse_digits(date.substr(0, 4), year) || !parse_digits(date.substr(4, 2), month) ||
      !parse_digits(date.substr(6, 2), day) || !parse_digits(time.substr(0, 2), hour) ||
      !parse_digits(time.substr(3, 2), minute) || !parse_digits(time.substr(6, 2), second) ||
      hour > 23 || minute > 59 || second > 59 || field.UpdateMillisec < 0 ||
      field.UpdateMillisec > 999) {
    return 0;
  }
  const std::chrono::year_month_day calendar_date{
      std::chrono::year{year}, std::chrono::month{static_cast<unsigned int>(month)},
      std::chrono::day{static_cast<unsigned int>(day)}};
  if (!calendar_date.ok()) return 0;
  const auto days = std::chrono::sys_days{calendar_date}.time_since_epoch();
  const std::int64_t midnight_seconds =
      static_cast<std::int64_t>(std::chrono::duration_cast<std::chrono::seconds>(days).count());
  constexpr std::int64_t kChinaUtcOffsetSeconds = 8 * 60 * 60;
  const std::int64_t local_seconds = static_cast<std::int64_t>(hour) * 3600 +
                                     static_cast<std::int64_t>(minute) * 60 + second;
  return (midnight_seconds + local_seconds - kChinaUtcOffsetSeconds) * 1'000'000'000LL +
         static_cast<std::int64_t>(field.UpdateMillisec) * 1'000'000LL;
}

// Decode a journal Raw frame (raw CThostFtdcDepthMarketDataField bytes) into a
// NormalizedTick. Returns false if the payload is not the expected CTP struct.
bool decode_ctp_frame(const md::SegmentReadResult& result, std::uint64_t tick_id,
                      std::string_view default_exchange, live::NormalizedTick& tick) {
  const auto& payload = result.frame.payload;
  if (payload.size() != sizeof(CThostFtdcDepthMarketDataField)) return false;
  CThostFtdcDepthMarketDataField field{};
  std::memcpy(&field, payload.data(), sizeof(field));

  tick = live::NormalizedTick{};
  tick.tick_id = tick_id;
  tick.instrument_sequence = tick_id;
  tick.callback_mono_ns = result.frame.header.receive_time_ns;
  tick.exchange_time_ns = ctp_exchange_time_ns(field);
  copy_text(tick.instrument, sizeof(tick.instrument),
            ctp_text(field.InstrumentID, sizeof(field.InstrumentID)));
  const std::string_view exchange = ctp_text(field.ExchangeID, sizeof(field.ExchangeID));
  copy_text(tick.exchange, sizeof(tick.exchange), exchange.empty() ? default_exchange : exchange);
  copy_text(tick.update_time, sizeof(tick.update_time),
            ctp_text(field.UpdateTime, sizeof(field.UpdateTime)));
  tick.update_millisec = static_cast<std::int32_t>(field.UpdateMillisec);
  tick.bid_volume = static_cast<std::int32_t>(field.BidVolume1);
  tick.ask_volume = static_cast<std::int32_t>(field.AskVolume1);
  tick.last_price = field.LastPrice;
  tick.bid_price = field.BidPrice1;
  tick.ask_price = field.AskPrice1;
  tick.upper_limit = field.UpperLimitPrice;
  tick.lower_limit = field.LowerLimitPrice;
  tick.open_interest = field.OpenInterest;
  tick.turnover = field.Turnover;
  tick.volume = static_cast<std::int64_t>(field.Volume);
  return true;
}

live::NormalizedTick make_synthetic_tick(std::uint64_t tick_id, double price) {  live::NormalizedTick tick{};
  tick.tick_id = tick_id;
  tick.instrument_sequence = tick_id;
  tick.callback_mono_ns = monotonic_now_ns();
  tick.exchange_time_ns = tick.callback_mono_ns;
  copy_text(tick.instrument, sizeof(tick.instrument), "rb2705");
  copy_text(tick.exchange, sizeof(tick.exchange), "SHFE");
  copy_text(tick.update_time, sizeof(tick.update_time), "15:00:00");
  tick.update_millisec = 0;
  tick.last_price = price;
  tick.bid_price = price - 1.0;
  tick.ask_price = price + 1.0;
  tick.upper_limit = price + 100.0;
  tick.lower_limit = price - 100.0;
  tick.volume = 1;
  tick.open_interest = 0;
  tick.turnover = price;
  return tick;
}

void print_usage() {
  std::cerr
      << "usage: md_replay <journal_dir> --rate <ticks_per_sec> [options]\n"
      << "  --rate N        ticks per second (required)\n"
      << "  --count N       total ticks to emit (default 0 = infinite)\n"
      << "  --loop          loop journal files forever\n"
      << "  --cpu N         pin to CPU\n"
      << "  --synthetic     don't read journal, generate synthetic ticks\n"
      << "  --price P       synthetic tick price (default 1000.0)\n"
      << "  --instrument ID only replay frames whose CTP InstrumentID matches\n"
      << "  --exchange ID   exchange used when the CTP frame has an empty ExchangeID\n";
}

int main(int argc, char** argv) {
  std::string journal_dir;  // optional when --synthetic

  double rate_hz = 0;
  std::uint64_t count = 0;
  bool loop = false;
  int cpu = -1;
  bool synthetic = false;
  double price = 1000.0;
  bool got_rate = false;
  std::string instrument_filter;
  std::string default_exchange = "SHFE";

  for (int i = 1; i < argc; ++i) {
    std::string_view a = argv[i];
    if (!a.starts_with("--")) {
      if (journal_dir.empty()) journal_dir = argv[i];
      else { std::cerr << "unexpected positional arg: " << a << "\n"; return 2; }
      continue;
    }
    auto next = [&](const char* name) -> const char* {
      if (i + 1 >= argc) throw std::runtime_error(std::string(name) + " needs value");
      return argv[++i];
    };
    if (a == "--rate") { rate_hz = std::stod(next("--rate")); got_rate = true; }
    else if (a == "--count") count = std::stoull(next("--count"));
    else if (a == "--loop") loop = true;
    else if (a == "--cpu") cpu = std::stoi(next("--cpu"));
    else if (a == "--synthetic") synthetic = true;
    else if (a == "--price") price = std::stod(next("--price"));
    else if (a == "--instrument") instrument_filter = next("--instrument");
    else if (a == "--exchange") default_exchange = next("--exchange");
    else if (a == "--help") { print_usage(); return 0; }
    else { std::cerr << "unknown arg: " << a << "\n"; print_usage(); return 2; }
  }

  if (!got_rate) { std::cerr << "--rate required\n"; print_usage(); return 2; }

  if (cpu >= 0) {
    cpu_set_t set; CPU_ZERO(&set); CPU_SET(cpu, &set);
    ::sched_setaffinity(0, sizeof(set), &set);
  }

  shm_impl::ShmWriter<live::NormalizedTick> writer(live::kTickQueue, live::kTickCapacity);

  const std::int64_t interval_ns = static_cast<std::int64_t>(1e9 / rate_hz);
  std::cerr << "[md_replay] rate=" << rate_hz << "Hz interval=" << interval_ns << "ns"
            << " count=" << count << " loop=" << (loop ? "yes" : "no")
            << " synthetic=" << (synthetic ? "yes" : "no")
            << " journal_dir=" << journal_dir << '\n';

  // --- Journal reader setup ------------------------------------------------
  std::vector<live::NormalizedTick> decoded_ticks;

  if (!synthetic) {
    auto files = md::list_segment_files(std::filesystem::path(journal_dir),
                                         md::SegmentStreamKind::Raw);
    if (files.empty()) {
      std::cerr << "[md_replay] no segment files found in " << journal_dir
                << " falling back to synthetic\n";
      synthetic = true;
    } else {
      std::cerr << "[md_replay] found " << files.size() << " segment files\n";
      // Raw streams must be read file by file: each (source, instrument) pair has
      // its own sequence, so SegmentStreamReader's global-stream ordering is wrong
      // for Raw and can stall.
      std::uint64_t frames_loaded = 0;
      std::uint64_t frames_skipped = 0;
      std::uint64_t decode_failed = 0;
      for (const auto& file : files) {
        md::SegmentReader reader(file);
        if (!reader.ok()) {
          std::cerr << "[md_replay] cannot open " << file.string() << ": "
                    << reader.last_error() << '\n';
          continue;
        }
        while (true) {
          auto result = reader.next();
          if (result.status == md::SegmentReadStatus::End) break;
          // Empty means this segment has frame_count==0 and next() will not
          // advance, so treat it as end-of-file for this segment.
          if (result.status == md::SegmentReadStatus::Empty) break;
          if (result.status == md::SegmentReadStatus::Corrupt ||
              result.status == md::SegmentReadStatus::Incomplete) {
            std::cerr << "[md_replay] frame status=" << static_cast<int>(result.status)
                      << " in " << file.filename().string() << " after " << frames_loaded
                      << " frames: " << result.error << '\n';
            break;
          }
          ++frames_loaded;
          live::NormalizedTick tick;
          if (!decode_ctp_frame(result, 0, default_exchange, tick)) {
            ++decode_failed;
            continue;
          }
          if (!instrument_filter.empty()) {
            const std::string_view decoded =
                ctp_text(tick.instrument, sizeof(tick.instrument));
            if (decoded != instrument_filter) { ++frames_skipped; continue; }
          }
          decoded_ticks.push_back(tick);
        }
      }
      std::cerr << "[md_replay] preloaded " << frames_loaded << " frames, decoded "
                << decoded_ticks.size() << " (decode_failed=" << decode_failed
                << " instrument_skipped=" << frames_skipped << ")\n";
      if (decoded_ticks.empty()) {
        std::cerr << "[md_replay] zero decodable frames, falling back to synthetic\n";
        synthetic = true;
      }
    }
  }

  // --- Main loop -----------------------------------------------------------
  std::uint64_t tick_id = 0;
  const std::int64_t start = monotonic_now_ns();
  std::int64_t next_slot = start;
  std::uint64_t misses = 0;

  while (count == 0 || tick_id < count) {
    std::int64_t now = monotonic_now_ns();
    if (now < next_slot) {
      std::this_thread::sleep_for(std::chrono::nanoseconds(next_slot - now));
    }
    // catch up if we missed slots
    now = monotonic_now_ns();
    while (now >= next_slot && (count == 0 || tick_id < count)) {
      live::NormalizedTick tick;
      if (synthetic || decoded_ticks.empty()) {
        tick = make_synthetic_tick(tick_id, price);
      } else {
        // Cycle through the recorded ticks; keep the recorded callback time for
        // provenance but stamp a fresh published time so latency is measured now.
        tick = decoded_ticks[tick_id % decoded_ticks.size()];
        tick.tick_id = tick_id;
        tick.instrument_sequence = tick_id;
      }
      tick.published_mono_ns = monotonic_now_ns();
      if (!writer.try_push(tick)) { ++misses; }
      ++tick_id;
      next_slot += interval_ns;
    }
  }

  const std::int64_t end = monotonic_now_ns();
  std::cerr << "[md_replay] done ticks=" << tick_id << " misses=" << misses
            << " elapsed=" << (end - start) / 1e9 << "s\n";
  return 0;
}
