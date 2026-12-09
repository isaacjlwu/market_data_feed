#include "market/ingest/raw_recorder.h"

#include "market/spsc_queue.h"

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <fstream>
#include <mutex>
#include <thread>
#include <utility>

namespace md::ingest {
namespace {

constexpr std::array<char, 8> kMagic{'M', 'D', 'R', 'A', 'W', '0', '0', '1'};

struct DiskHeader {
  std::array<char, 8> magic{};
  std::uint32_t version{1};
  std::uint32_t header_bytes{sizeof(DiskHeader)};
  std::uint8_t capture_kind{0};
  std::uint8_t protocol{0};
  std::uint16_t source_id{0};
  std::uint32_t payload_bytes{0};
  std::uint32_t crc32{0};
  std::uint64_t session_id{0};
  std::int64_t source_sequence{0};
  std::int64_t exchange_time_ns{0};
  std::int64_t receive_time_ns{0};
};

static_assert(std::is_standard_layout_v<DiskHeader>);

std::uint32_t crc32(const std::uint8_t* data, std::size_t size) {
  std::uint32_t crc = 0xFFFFFFFFU;
  for (std::size_t index = 0; index < size; ++index) {
    crc ^= data[index];
    for (int bit = 0; bit < 8; ++bit) {
      crc = (crc >> 1U) ^ (0xEDB88320U & (0U - (crc & 1U)));
    }
  }
  return ~crc;
}

struct Slot {
  RawRecord record;
  std::uint32_t crc{0};
};

}  // namespace

struct RawRecorder::Impl {
  Impl(const std::string& output_path, std::size_t capacity, std::size_t max_payload_size)
      : path(output_path), max_payload(max_payload_size), slots(capacity),
        free_slots(capacity), ready_slots(capacity), output(path, std::ios::binary | std::ios::trunc) {
    if (!output) {
      error = "cannot open raw journal: " + path;
      failed.store(true, std::memory_order_release);
      return;
    }
    for (std::size_t index = 0; index < capacity; ++index) {
      slots[index].record.bytes.reserve(max_payload);
      if (!free_slots.try_push(index)) {
        error = "cannot initialize raw journal slots";
        failed.store(true, std::memory_order_release);
        return;
      }
    }
    worker = std::thread([this] { run(); });
  }

  ~Impl() {
    if (worker.joinable()) {
      stop.store(true, std::memory_order_release);
      worker.join();
    }
  }

  void run() {
    while (!stop.load(std::memory_order_acquire) || !ready_slots.empty()) {
      std::size_t index = 0;
      if (!ready_slots.try_pop(index)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      auto& slot = slots[index];
      const auto& record = slot.record;
      DiskHeader header;
      std::copy(kMagic.begin(), kMagic.end(), header.magic.begin());
      header.capture_kind = static_cast<std::uint8_t>(record.capture_kind);
      header.protocol = static_cast<std::uint8_t>(record.protocol);
      header.source_id = record.source_id;
      header.payload_bytes = static_cast<std::uint32_t>(record.bytes.size());
      header.crc32 = slot.crc;
      header.session_id = record.session_id;
      header.source_sequence = record.source_sequence;
      header.exchange_time_ns = record.exchange_time_ns;
      header.receive_time_ns = record.receive_time_ns;
      output.write(reinterpret_cast<const char*>(&header), sizeof(header));
      if (!record.bytes.empty()) {
        output.write(reinterpret_cast<const char*>(record.bytes.data()),
                     static_cast<std::streamsize>(record.bytes.size()));
      }
      if (!output) {
        error = "raw journal write failed";
        failed.store(true, std::memory_order_release);
      } else {
        recorded.fetch_add(1, std::memory_order_release);
      }
      free_slots.try_push(index);
      flush_cv.notify_all();
    }
    output.flush();
  }

  std::string path;
  std::size_t max_payload;
  std::vector<Slot> slots;
  SpscQueue<std::size_t> free_slots;
  SpscQueue<std::size_t> ready_slots;
  std::ofstream output;
  std::thread worker;
  std::atomic<bool> stop{false};
  std::atomic<bool> failed{false};
  std::atomic<std::uint64_t> submitted{0};
  std::atomic<std::uint64_t> recorded{0};
  std::atomic<std::uint64_t> dropped{0};
  std::mutex flush_mutex;
  std::condition_variable flush_cv;
  std::string error;
};

RawRecorder::RawRecorder(const std::string& path, std::size_t queue_capacity,
                         std::size_t max_payload)
    : impl_(std::make_unique<Impl>(path, queue_capacity, max_payload)) {}
RawRecorder::~RawRecorder() { close(); }

bool RawRecorder::ok() const noexcept {
  return impl_ && !impl_->failed.load(std::memory_order_acquire);
}

bool RawRecorder::try_record(const RawRecordView& input) noexcept {
  if (!ok() || impl_->stop.load(std::memory_order_acquire) || input.size == 0 ||
      input.size > impl_->max_payload || input.data == nullptr) {
    if (impl_) impl_->dropped.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  std::size_t index = 0;
  if (!impl_->free_slots.try_pop(index)) {
    impl_->dropped.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  auto& slot = impl_->slots[index];
  auto& record = slot.record;
  record.capture_kind = input.capture_kind;
  record.protocol = input.protocol;
  record.source_id = input.source_id;
  record.session_id = input.session_id;
  record.source_sequence = input.source_sequence;
  record.exchange_time_ns = input.exchange_time_ns;
  record.receive_time_ns = input.receive_time_ns;
  record.bytes.resize(input.size);
  std::memcpy(record.bytes.data(), input.data, input.size);
  slot.crc = crc32(input.data, input.size);
  if (!impl_->ready_slots.try_push(index)) {
    impl_->free_slots.try_push(index);
    impl_->dropped.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  impl_->submitted.fetch_add(1, std::memory_order_release);
  return true;
}

bool RawRecorder::flush() {
  if (!impl_ || impl_->failed.load(std::memory_order_acquire)) return false;
  const auto target = impl_->submitted.load(std::memory_order_acquire);
  std::unique_lock lock(impl_->flush_mutex);
  impl_->flush_cv.wait(lock, [&] {
    return impl_->recorded.load(std::memory_order_acquire) >= target ||
           impl_->failed.load(std::memory_order_acquire);
  });
  impl_->output.flush();
  return impl_->output.good() && !impl_->failed.load(std::memory_order_acquire);
}

void RawRecorder::close() noexcept {
  if (!impl_ || impl_->stop.exchange(true, std::memory_order_acq_rel)) return;
  if (impl_->worker.joinable()) impl_->worker.join();
  impl_->output.flush();
  impl_->output.close();
}

std::uint64_t RawRecorder::recorded() const noexcept {
  return impl_ ? impl_->recorded.load(std::memory_order_acquire) : 0;
}
std::uint64_t RawRecorder::dropped() const noexcept {
  return impl_ ? impl_->dropped.load(std::memory_order_acquire) : 0;
}
const std::string& RawRecorder::last_error() const noexcept { return impl_->error; }

bool RawRecorder::read(const std::string& path, std::vector<RawRecord>& records,
                       std::string& error) {
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    error = "cannot open raw journal";
    return false;
  }
  while (true) {
    DiskHeader header;
    input.read(reinterpret_cast<char*>(&header), sizeof(header));
    if (input.eof() && input.gcount() == 0) return true;
    if (input.gcount() != static_cast<std::streamsize>(sizeof(header))) {
      error = "truncated raw header";
      return false;
    }
    if (header.magic != kMagic || header.version != 1 || header.header_bytes != sizeof(header) ||
        header.payload_bytes == 0 || header.payload_bytes > 16 * 1024 * 1024) {
      error = "invalid raw header";
      return false;
    }
    RawRecord record;
    record.capture_kind = static_cast<CaptureKind>(header.capture_kind);
    record.protocol = static_cast<Protocol>(header.protocol);
    record.source_id = header.source_id;
    record.session_id = header.session_id;
    record.source_sequence = header.source_sequence;
    record.exchange_time_ns = header.exchange_time_ns;
    record.receive_time_ns = header.receive_time_ns;
    record.bytes.resize(header.payload_bytes);
    input.read(reinterpret_cast<char*>(record.bytes.data()), header.payload_bytes);
    if (input.gcount() != static_cast<std::streamsize>(header.payload_bytes)) {
      error = "truncated raw payload";
      return false;
    }
    if (crc32(record.bytes.data(), record.bytes.size()) != header.crc32) {
      error = "raw payload CRC mismatch";
      return false;
    }
    records.push_back(std::move(record));
  }
}

}  // namespace md::ingest
