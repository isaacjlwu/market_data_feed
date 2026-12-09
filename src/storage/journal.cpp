#include "market/storage/journal.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <future>
#include <limits>
#include <map>
#include <mutex>
#include <stdexcept>
#include <system_error>
#include <sys/mman.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <zlib.h>

namespace md {
namespace {

constexpr char kJournalMagic[4] = {'M', 'D', 'J', '1'};
constexpr char kSnapshotMagic[4] = {'M', 'D', 'S', '1'};
constexpr std::size_t kSnapshotHeaderSize = 48;
constexpr std::size_t kRecordSize = kJournalHeaderSize + sizeof(MarketEvent);
std::atomic<std::uint64_t> temporary_file_counter{0};

void store16(std::byte* output, std::uint16_t value) {
  for (int i = 0; i < 2; ++i) {
    output[i] = static_cast<std::byte>((value >> (i * 8)) & 0xffU);
  }
}

void store32(std::byte* output, std::uint32_t value) {
  for (int i = 0; i < 4; ++i) {
    output[i] = static_cast<std::byte>((value >> (i * 8)) & 0xffU);
  }
}

void store64(std::byte* output, std::uint64_t value) {
  for (int i = 0; i < 8; ++i) {
    output[i] = static_cast<std::byte>((value >> (i * 8)) & 0xffU);
  }
}

std::uint16_t load16(const std::byte* input) {
  std::uint16_t value = 0;
  for (int i = 0; i < 2; ++i) {
    value = static_cast<std::uint16_t>(
        value | (static_cast<std::uint32_t>(std::to_integer<unsigned>(input[i]))
                 << (i * 8)));
  }
  return value;
}

std::uint32_t load32(const std::byte* input) {
  std::uint32_t value = 0;
  for (int i = 0; i < 4; ++i) {
    value |= static_cast<std::uint32_t>(std::to_integer<unsigned>(input[i]))
             << (i * 8);
  }
  return value;
}

std::uint64_t load64(const std::byte* input) {
  std::uint64_t value = 0;
  for (int i = 0; i < 8; ++i) {
    value |= static_cast<std::uint64_t>(std::to_integer<unsigned>(input[i]))
             << (i * 8);
  }
  return value;
}

class FileDescriptor {
 public:
  FileDescriptor() = default;
  explicit FileDescriptor(int value) : value_(value) {}
  ~FileDescriptor() { close(); }

  FileDescriptor(const FileDescriptor&) = delete;
  FileDescriptor& operator=(const FileDescriptor&) = delete;
  FileDescriptor(FileDescriptor&& other) noexcept
      : value_(std::exchange(other.value_, -1)) {}
  FileDescriptor& operator=(FileDescriptor&& other) noexcept {
    if (this != &other) {
      close();
      value_ = std::exchange(other.value_, -1);
    }
    return *this;
  }

  int get() const { return value_; }

  int close() {
    if (value_ < 0) {
      return 0;
    }
    const int result = ::close(value_);
    value_ = -1;
    return result;
  }

 private:
  int value_{-1};
};

enum class ReadResult { Ok, EndOfFile, Error };

ReadResult read_at(int fd, std::uint64_t offset, void* output,
                   std::size_t size) {
  auto* bytes = static_cast<std::byte*>(output);
  std::size_t completed = 0;
  while (completed < size) {
    if (offset + completed >
        static_cast<std::uint64_t>(std::numeric_limits<off_t>::max())) {
      errno = EOVERFLOW;
      return ReadResult::Error;
    }
    const auto count = ::pread(fd, bytes + completed, size - completed,
                               static_cast<off_t>(offset + completed));
    if (count > 0) {
      completed += static_cast<std::size_t>(count);
      continue;
    }
    if (count == 0) {
      return ReadResult::EndOfFile;
    }
    if (errno != EINTR) {
      return ReadResult::Error;
    }
  }
  return ReadResult::Ok;
}

void write_all(int fd, const std::byte* bytes, std::size_t size) {
  std::size_t completed = 0;
  while (completed < size) {
    const auto count = ::write(fd, bytes + completed, size - completed);
    if (count > 0) {
      completed += static_cast<std::size_t>(count);
      continue;
    }
    if (count < 0 && errno == EINTR) {
      continue;
    }
    if (count == 0) {
      errno = EIO;
    }
    throw std::system_error(errno, std::generic_category(), "journal write");
  }
}

bool valid_header(const std::byte* header) {
  std::array<std::byte, kJournalHeaderSize> checksum_header{};
  std::copy_n(header, kJournalHeaderSize, checksum_header.begin());
  std::fill_n(checksum_header.begin() + 28, 4, std::byte{0});
  return std::memcmp(header, kJournalMagic, sizeof(kJournalMagic)) == 0 &&
         load16(header + 4) == kJournalVersion &&
         load16(header + 6) == kJournalHeaderSize &&
         load32(header + 8) == sizeof(MarketEvent) &&
         load32(header + 12) == kRecordSize && load64(header + 16) != 0 &&
         load32(header + 28) == crc32(checksum_header);
}

struct ScanResult {
  RecoveryReport report{};
  std::vector<MarketEvent> events{};
};

struct ParallelChunkResult {
  std::size_t first_record{0};
  std::size_t valid_records{0};
  std::uint64_t last_sequence{0};
  RecoveryStatus status{RecoveryStatus::Ok};
};

void scan_parallel_chunk(const std::byte* bytes, MarketEvent* events,
                         std::size_t first_record, std::size_t end_record,
                         ParallelChunkResult& result) {
  result.first_record = first_record;
  std::uint64_t previous_sequence = 0;
  for (std::size_t index = first_record; index < end_record; ++index) {
    const std::byte* header = bytes + index * kRecordSize;
    if (!valid_header(header)) {
      result.status = RecoveryStatus::CorruptRecord;
      return;
    }
    const auto sequence = load64(header + 16);
    const std::span<const std::byte> payload(header + kJournalHeaderSize,
                                             sizeof(MarketEvent));
    if (load32(header + 24) != crc32(payload) ||
        (index != first_record && sequence != previous_sequence + 1)) {
      result.status = RecoveryStatus::CorruptRecord;
      return;
    }
    std::memcpy(events + index, header + kJournalHeaderSize,
                sizeof(MarketEvent));
    previous_sequence = sequence;
    result.last_sequence = sequence;
    ++result.valid_records;
  }
}

ScanResult scan_journal_parallel(int fd, std::uint64_t file_size) {
  ScanResult result;
  result.report.file_size = file_size;
  const auto full_records = static_cast<std::size_t>(file_size / kRecordSize);
  result.events.resize(full_records);
  void* mapping = ::mmap(nullptr, static_cast<std::size_t>(file_size), PROT_READ,
                         MAP_PRIVATE, fd, 0);
  if (mapping == MAP_FAILED) {
    result.report.status = RecoveryStatus::IoError;
    result.events.clear();
    return result;
  }
  struct MappingGuard {
    void* data;
    std::size_t size;
    ~MappingGuard() { ::munmap(data, size); }
  } guard{mapping, static_cast<std::size_t>(file_size)};
  const auto* bytes = static_cast<const std::byte*>(mapping);

  const unsigned detected = std::max(1U, std::thread::hardware_concurrency());
  const std::size_t worker_count =
      std::min({full_records, static_cast<std::size_t>(detected),
                static_cast<std::size_t>(16)});
  std::vector<ParallelChunkResult> chunks(worker_count);
  std::vector<std::future<void>> workers;
  workers.reserve(worker_count - 1);
  for (std::size_t worker = 0; worker < worker_count; ++worker) {
    const std::size_t first = full_records * worker / worker_count;
    const std::size_t end = full_records * (worker + 1) / worker_count;
    if (worker == 0) {
      scan_parallel_chunk(bytes, result.events.data(), first, end, chunks[0]);
    } else {
      workers.push_back(std::async(std::launch::async, scan_parallel_chunk, bytes,
                                   result.events.data(), first, end,
                                   std::ref(chunks[worker])));
    }
  }
  for (auto& worker : workers) {
    worker.get();
  }

  std::size_t valid_records = 0;
  std::uint64_t expected_sequence = 0;
  bool have_sequence = false;
  for (const auto& chunk : chunks) {
    if (chunk.valid_records != 0) {
      const std::byte* first_header = bytes + chunk.first_record * kRecordSize;
      const auto first_sequence = load64(first_header + 16);
      if (have_sequence && first_sequence != expected_sequence) {
        result.report.status = RecoveryStatus::CorruptRecord;
        break;
      }
      valid_records += chunk.valid_records;
      expected_sequence = chunk.last_sequence + 1;
      have_sequence = true;
    }
    if (chunk.status != RecoveryStatus::Ok) {
      result.report.status = chunk.status;
      break;
    }
  }
  result.events.resize(valid_records);
  result.report.records = valid_records;
  result.report.valid_bytes = valid_records * kRecordSize;
  result.report.fault_offset = result.report.valid_bytes;
  if (valid_records != 0) {
    result.report.last_local_sequence = result.events.back().local_sequence;
  }
  if (result.report.status == RecoveryStatus::Ok &&
      result.report.valid_bytes != file_size) {
    const std::byte* tail = bytes + result.report.valid_bytes;
    const std::size_t tail_size = static_cast<std::size_t>(file_size) -
                                  static_cast<std::size_t>(result.report.valid_bytes);
    if (tail_size >= kJournalHeaderSize && !valid_header(tail)) {
      result.report.status = RecoveryStatus::CorruptRecord;
    } else {
      result.report.status = RecoveryStatus::IncompleteTail;
    }
  }
  if (result.report.status == RecoveryStatus::Ok) {
    result.report.fault_offset = file_size;
  }
  return result;
}

ScanResult scan_journal(const std::filesystem::path& path, bool keep_events) {
  ScanResult result;
  auto& report = result.report;
  FileDescriptor file(::open(path.c_str(), O_RDONLY | O_CLOEXEC));
  if (file.get() < 0) {
    if (errno == ENOENT) {
      return result;
    }
    report.status = RecoveryStatus::IoError;
    return result;
  }

  struct stat metadata {};
  if (::fstat(file.get(), &metadata) != 0 || metadata.st_size < 0) {
    report.status = RecoveryStatus::IoError;
    return result;
  }
  report.file_size = static_cast<std::uint64_t>(metadata.st_size);
  if (keep_events && report.file_size >= 4096 * kRecordSize) {
    return scan_journal_parallel(file.get(), report.file_size);
  }

  constexpr std::size_t kScanBufferSize =
      (1024 * 1024 / kRecordSize) * kRecordSize;
  std::vector<std::byte> buffer(kScanBufferSize);
  if (keep_events) {
    result.events.reserve(static_cast<std::size_t>(report.file_size / kRecordSize));
  }
  std::uint64_t offset = 0;
  while (offset < report.file_size) {
    const auto requested = static_cast<std::size_t>(
        std::min<std::uint64_t>(buffer.size(), report.file_size - offset));
    const auto read_result =
        read_at(file.get(), offset, buffer.data(), requested);
    if (read_result == ReadResult::Error) {
      report.status = RecoveryStatus::IoError;
      break;
    }
    if (read_result == ReadResult::EndOfFile) {
      report.status = RecoveryStatus::IncompleteTail;
      break;
    }

    std::size_t chunk_offset = 0;
    while (chunk_offset < requested) {
      report.fault_offset = offset;
      if (report.file_size - offset < kJournalHeaderSize) {
        report.status = RecoveryStatus::IncompleteTail;
        break;
      }

      const std::byte* header = buffer.data() + chunk_offset;
      std::array<std::byte, kJournalHeaderSize> checksum_header{};
      std::copy_n(header, kJournalHeaderSize, checksum_header.begin());
      std::fill_n(checksum_header.begin() + 28, 4, std::byte{0});
      const bool header_valid =
          std::memcmp(header, kJournalMagic, sizeof(kJournalMagic)) == 0 &&
          load16(header + 4) == kJournalVersion &&
          load16(header + 6) == kJournalHeaderSize &&
          load32(header + 8) == sizeof(MarketEvent) &&
          load32(header + 12) == kRecordSize &&
          load64(header + 16) != 0 &&
          load32(header + 28) == crc32(checksum_header);
      if (!header_valid) {
        report.status = RecoveryStatus::CorruptRecord;
        break;
      }

      if (report.file_size - offset < kRecordSize) {
        report.status = RecoveryStatus::IncompleteTail;
        break;
      }
      MarketEvent local_event{};
      if (keep_events) {
        result.events.emplace_back();
      }
      MarketEvent& event = keep_events ? result.events.back() : local_event;
      std::memcpy(&event, header + kJournalHeaderSize, sizeof(event));
      const auto sequence = load64(header + 16);
      const std::span<const std::byte> payload(header + kJournalHeaderSize,
                                               sizeof(event));
      const bool payload_valid = load32(header + 24) == crc32(payload);
      const bool sequence_valid =
          report.records == 0 || sequence == report.last_local_sequence + 1;
      if (!payload_valid || !sequence_valid) {
        if (keep_events) {
          result.events.pop_back();
        }
        report.status = RecoveryStatus::CorruptRecord;
        break;
      }

      report.last_local_sequence = sequence;
      ++report.records;
      offset += kRecordSize;
      chunk_offset += kRecordSize;
      report.valid_bytes = offset;
    }
    if (report.status != RecoveryStatus::Ok) {
      break;
    }
  }

  if (report.status == RecoveryStatus::Ok) {
    report.fault_offset = report.file_size;
  }
  return result;
}

void encode_record(const MarketEvent& event, std::byte* output) {
  std::fill_n(output, kRecordSize, std::byte{0});
  std::memcpy(output, kJournalMagic, sizeof(kJournalMagic));
  store16(output + 4, kJournalVersion);
  store16(output + 6, kJournalHeaderSize);
  store32(output + 8, sizeof(MarketEvent));
  store32(output + 12, kRecordSize);
  store64(output + 16, event.local_sequence);
  std::memcpy(output + kJournalHeaderSize, &event, sizeof(event));
  const std::span<const std::byte> payload(output + kJournalHeaderSize,
                                           sizeof(event));
  store32(output + 24, crc32(payload));
  const std::span<const std::byte> header(output, kJournalHeaderSize);
  store32(output + 28, crc32(header));
}

std::vector<std::byte> encode_snapshot(const Snapshot& snapshot) {
  const std::size_t payload_size =
      snapshot.latest_quotes.size() * sizeof(MarketEvent);
  std::vector<std::byte> bytes(kSnapshotHeaderSize + payload_size,
                               std::byte{0});
  std::memcpy(bytes.data(), kSnapshotMagic, sizeof(kSnapshotMagic));
  store16(bytes.data() + 4, kJournalVersion);
  store16(bytes.data() + 6, kSnapshotHeaderSize);
  store64(bytes.data() + 8, snapshot.last_local_sequence);
  store64(bytes.data() + 16, snapshot.latest_quotes.size());
  store64(bytes.data() + 24, payload_size);
  store32(bytes.data() + 32, sizeof(MarketEvent));
  for (std::size_t i = 0; i < snapshot.latest_quotes.size(); ++i) {
    std::memcpy(bytes.data() + kSnapshotHeaderSize + i * sizeof(MarketEvent),
                &snapshot.latest_quotes[i], sizeof(MarketEvent));
  }
  const std::span<const std::byte> payload(bytes.data() + kSnapshotHeaderSize,
                                           payload_size);
  store32(bytes.data() + 36, crc32(payload));
  const std::span<const std::byte> header(bytes.data(), kSnapshotHeaderSize);
  store32(bytes.data() + 40, crc32(header));
  return bytes;
}

void publish_snapshot(const std::filesystem::path& path,
                      const Snapshot& snapshot) {
  const auto bytes = encode_snapshot(snapshot);
  auto temporary = path;
  temporary += ".tmp." + std::to_string(::getpid()) + "." +
               std::to_string(temporary_file_counter.fetch_add(1));
  FileDescriptor file(
      ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644));
  if (file.get() < 0) {
    throw std::system_error(errno, std::generic_category(),
                            "create snapshot temporary file");
  }

  struct TemporaryFile {
    std::filesystem::path path;
    bool published{false};
    ~TemporaryFile() {
      if (!published) {
        std::error_code ignored;
        std::filesystem::remove(path, ignored);
      }
    }
  } guard{temporary};

  try {
    write_all(file.get(), bytes.data(), bytes.size());
    if (::fsync(file.get()) != 0) {
      throw std::system_error(errno, std::generic_category(),
                              "fsync snapshot temporary file");
    }
    if (file.close() != 0) {
      throw std::system_error(errno, std::generic_category(),
                              "close snapshot temporary file");
    }
    std::filesystem::rename(temporary, path);
    guard.published = true;
  } catch (...) {
    file.close();
    throw;
  }
}

using QuoteMap = std::map<std::uint32_t, MarketEvent>;

std::vector<MarketEvent> quote_vector(const QuoteMap& quotes) {
  std::vector<MarketEvent> result;
  result.reserve(quotes.size());
  for (const auto& [instrument, event] : quotes) {
    result.push_back(event);
  }
  return result;
}

}  // namespace

std::uint32_t crc32(std::span<const std::byte> bytes) noexcept {
  return static_cast<std::uint32_t>(
      ::crc32_z(0, reinterpret_cast<const Bytef*>(bytes.data()), bytes.size()));
}

struct AsyncJournal::Impl {
  Impl(const std::filesystem::path& journal_path, std::size_t capacity)
      : path(journal_path), queue_capacity(capacity) {
    if (queue_capacity == 0) {
      throw std::invalid_argument("journal queue capacity must be positive");
    }
    const auto recovered = AsyncJournal::recover(path);
    if (recovered.status == RecoveryStatus::IoError) {
      throw std::runtime_error("unable to read journal: " + path.string());
    }
    if (recovered.last_local_sequence ==
        std::numeric_limits<std::uint64_t>::max()) {
      throw std::overflow_error("journal sequence exhausted");
    }
    next_sequence = recovered.last_local_sequence + 1;
    next_record_offset = recovered.valid_bytes;
    last_accepted_sequence = recovered.last_local_sequence;
    last_written_sequence = recovered.last_local_sequence;
    const auto existing = scan_journal(path, true);
    if (existing.report.status == RecoveryStatus::IoError) {
      throw std::runtime_error("unable to restore journal state: " +
                               path.string());
    }
    for (const auto& event : existing.events) {
      if (event.kind == EventKind::Quote) {
        latest_quotes[event.instrument_id] = event;
      }
    }

    file = FileDescriptor(
        ::open(path.c_str(), O_CREAT | O_RDWR | O_APPEND | O_CLOEXEC, 0644));
    if (file.get() < 0) {
      throw std::system_error(errno, std::generic_category(),
                              "open journal: " + path.string());
    }
    worker = std::thread([this] { run(); });
  }

  std::optional<std::uint64_t> append(const MarketEvent& input, bool preserve_sequence) {
    std::lock_guard append_lock(append_mutex);
    MarketEvent event = input;
    const auto sequence = preserve_sequence ? input.local_sequence : next_sequence;
    if (preserve_sequence && sequence != next_sequence) return std::nullopt;
    event.local_sequence = sequence;
    event.record_index = sequence - 1;
    event.record_offset = next_record_offset;
    {
      std::lock_guard queue_lock(queue_mutex);
      if (closed || stopping || failed.load(std::memory_order_relaxed)) {
        return std::nullopt;
      }
      if (queue.size() >= queue_capacity) {
        dropped.fetch_add(1, std::memory_order_relaxed);
        return std::nullopt;
      }
      queue.push_back(event);
    }

    ++next_sequence;
    next_record_offset += kRecordSize;
    last_accepted_sequence.store(sequence, std::memory_order_release);
    accepted.fetch_add(1, std::memory_order_relaxed);
    if (event.kind == EventKind::Quote) {
      latest_quotes[event.instrument_id] = event;
    }
    queue_cv.notify_one();
    return sequence;
  }

  bool flush() {
    const auto target = last_accepted_sequence.load(std::memory_order_acquire);
    std::unique_lock lock(queue_mutex);
    written_cv.wait(lock, [&] {
      return failed.load(std::memory_order_relaxed) ||
             last_written_sequence.load(std::memory_order_acquire) >= target;
    });
    return !failed.load(std::memory_order_relaxed);
  }

  bool checkpoint() {
    if (!flush()) {
      return false;
    }
    std::lock_guard fd_lock(fd_mutex);
    {
      std::lock_guard queue_lock(queue_mutex);
      if (closed) {
        return false;
      }
    }
    if (::fsync(file.get()) != 0) {
      error_code.store(errno, std::memory_order_relaxed);
      failed.store(true, std::memory_order_relaxed);
      written_cv.notify_all();
      return false;
    }
    checkpoints.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  void close() {
    std::lock_guard append_lock(append_mutex);
    {
      std::lock_guard queue_lock(queue_mutex);
      if (closed) {
        return;
      }
      stopping = true;
    }
    queue_cv.notify_all();
    if (worker.joinable()) {
      worker.join();
    }
    std::lock_guard fd_lock(fd_mutex);
    file.close();
    {
      std::lock_guard queue_lock(queue_mutex);
      closed = true;
    }
    written_cv.notify_all();
  }

  Snapshot write_snapshot(const std::filesystem::path& snapshot_path) {
    std::lock_guard append_lock(append_mutex);
    if (!flush()) {
      throw std::runtime_error("cannot snapshot a failed journal");
    }
    Snapshot snapshot;
    snapshot.last_local_sequence =
        last_accepted_sequence.load(std::memory_order_acquire);
    snapshot.latest_quotes = quote_vector(latest_quotes);
    publish_snapshot(snapshot_path, snapshot);
    return snapshot;
  }

  JournalStats stats() const {
    std::lock_guard queue_lock(queue_mutex);
    return JournalStats{
        accepted.load(std::memory_order_relaxed),
        dropped.load(std::memory_order_relaxed),
        written.load(std::memory_order_relaxed),
        batches.load(std::memory_order_relaxed),
        checkpoints.load(std::memory_order_relaxed),
        queue.size(),
        queue_capacity,
        closed,
        failed.load(std::memory_order_relaxed),
        error_code.load(std::memory_order_relaxed),
    };
  }

  void run() {
    for (;;) {
      std::vector<MarketEvent> batch;
      std::size_t batch_bytes = 0;
      {
        std::unique_lock lock(queue_mutex);
        queue_cv.wait(lock, [&] {
          return stopping || failed.load(std::memory_order_relaxed) ||
                 !queue.empty();
        });
        if (failed.load(std::memory_order_relaxed)) {
          queue.clear();
          written_cv.notify_all();
          return;
        }
        if (stopping && queue.empty()) {
          return;
        }

        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(1);
        while (batch.size() < kJournalBatchRecords) {
          while (!queue.empty() && batch.size() < kJournalBatchRecords &&
                 (batch.empty() || batch_bytes + kRecordSize <=
                                       kJournalBatchBytes)) {
            batch.push_back(queue.front());
            queue.pop_front();
            batch_bytes += kRecordSize;
          }
          if (stopping || batch.size() == kJournalBatchRecords ||
              (batch_bytes > 0 && batch_bytes + kRecordSize >
                                      kJournalBatchBytes)) {
            break;
          }
          if (std::chrono::steady_clock::now() >= deadline) {
            break;
          }
          queue_cv.wait_until(lock, deadline);
        }
      }

      if (batch.empty()) {
        continue;
      }
      std::vector<std::byte> bytes(batch.size() * kRecordSize);
      for (std::size_t i = 0; i < batch.size(); ++i) {
        encode_record(batch[i], bytes.data() + i * kRecordSize);
      }
      try {
        write_all(file.get(), bytes.data(), bytes.size());
      } catch (const std::system_error& error) {
        error_code.store(error.code().value(), std::memory_order_relaxed);
        failed.store(true, std::memory_order_relaxed);
        std::lock_guard queue_lock(queue_mutex);
        queue.clear();
        written_cv.notify_all();
        return;
      }
      written.fetch_add(batch.size(), std::memory_order_relaxed);
      batches.fetch_add(1, std::memory_order_relaxed);
      last_written_sequence.store(batch.back().local_sequence,
                                  std::memory_order_release);
      written_cv.notify_all();
    }
  }

  std::filesystem::path path;
  std::size_t queue_capacity;
  FileDescriptor file;
  std::thread worker;

  mutable std::mutex append_mutex;
  std::uint64_t next_sequence{1};
  std::uint64_t next_record_offset{0};
  QuoteMap latest_quotes;

  mutable std::mutex queue_mutex;
  std::condition_variable queue_cv;
  std::condition_variable written_cv;
  std::deque<MarketEvent> queue;
  bool stopping{false};
  bool closed{false};

  std::mutex fd_mutex;
  std::atomic<std::uint64_t> last_accepted_sequence{0};
  std::atomic<std::uint64_t> last_written_sequence{0};
  std::atomic<std::uint64_t> accepted{0};
  std::atomic<std::uint64_t> dropped{0};
  std::atomic<std::uint64_t> written{0};
  std::atomic<std::uint64_t> batches{0};
  std::atomic<std::uint64_t> checkpoints{0};
  std::atomic<bool> failed{false};
  std::atomic<int> error_code{0};
};

AsyncJournal::AsyncJournal(const std::filesystem::path& path,
                           std::size_t queue_capacity)
    : impl_(std::make_unique<Impl>(path, queue_capacity)) {}

AsyncJournal::~AsyncJournal() { impl_->close(); }

std::optional<std::uint64_t> AsyncJournal::append(const MarketEvent& event) {
  return impl_->append(event, false);
}

std::optional<std::uint64_t> AsyncJournal::append_sequenced(const MarketEvent& event) {
  return impl_->append(event, true);
}

bool AsyncJournal::flush() { return impl_->flush(); }

bool AsyncJournal::checkpoint() { return impl_->checkpoint(); }

void AsyncJournal::close() { impl_->close(); }

JournalStats AsyncJournal::stats() const { return impl_->stats(); }

std::uint64_t AsyncJournal::last_local_sequence() const {
  return impl_->last_accepted_sequence.load(std::memory_order_acquire);
}

Snapshot AsyncJournal::write_snapshot(
    const std::filesystem::path& snapshot_path) {
  return impl_->write_snapshot(snapshot_path);
}

RecoveryReport AsyncJournal::recover(
    const std::filesystem::path& journal_path) {
  auto result = scan_journal(journal_path, false);
  if (result.report.status == RecoveryStatus::CorruptRecord ||
      result.report.status == RecoveryStatus::IncompleteTail) {
    std::filesystem::resize_file(journal_path, result.report.valid_bytes);
    result.report.repaired = true;
  }
  return result.report;
}

Snapshot AsyncJournal::load_snapshot(
    const std::filesystem::path& snapshot_path) {
  FileDescriptor file(::open(snapshot_path.c_str(), O_RDONLY | O_CLOEXEC));
  if (file.get() < 0) {
    throw std::system_error(errno, std::generic_category(),
                            "open snapshot: " + snapshot_path.string());
  }
  struct stat metadata {};
  if (::fstat(file.get(), &metadata) != 0 || metadata.st_size < 0) {
    throw std::system_error(errno, std::generic_category(), "stat snapshot");
  }
  const auto file_size = static_cast<std::uint64_t>(metadata.st_size);
  if (file_size < kSnapshotHeaderSize ||
      file_size > std::numeric_limits<std::size_t>::max()) {
    throw std::runtime_error("invalid snapshot size");
  }
  std::vector<std::byte> bytes(static_cast<std::size_t>(file_size));
  if (read_at(file.get(), 0, bytes.data(), bytes.size()) != ReadResult::Ok) {
    throw std::runtime_error("incomplete snapshot");
  }

  std::array<std::byte, kSnapshotHeaderSize> checksum_header{};
  std::copy_n(bytes.begin(), kSnapshotHeaderSize, checksum_header.begin());
  std::fill_n(checksum_header.begin() + 40, 4, std::byte{0});
  const std::span<const std::byte> header(bytes.data(), kSnapshotHeaderSize);
  if (std::memcmp(bytes.data(), kSnapshotMagic, sizeof(kSnapshotMagic)) != 0 ||
      load16(bytes.data() + 4) != kJournalVersion ||
      load16(bytes.data() + 6) != kSnapshotHeaderSize ||
      load32(bytes.data() + 32) != sizeof(MarketEvent) ||
      load32(bytes.data() + 40) != crc32(checksum_header)) {
    throw std::runtime_error("invalid snapshot header");
  }

  const auto quote_count = load64(bytes.data() + 16);
  const auto payload_size = load64(bytes.data() + 24);
  if (payload_size != file_size - kSnapshotHeaderSize ||
      quote_count > std::numeric_limits<std::size_t>::max() ||
      quote_count > std::numeric_limits<std::uint64_t>::max() /
                        sizeof(MarketEvent) ||
      payload_size != quote_count * sizeof(MarketEvent)) {
    throw std::runtime_error("invalid snapshot payload size");
  }
  const std::span<const std::byte> payload(bytes.data() + kSnapshotHeaderSize,
                                           static_cast<std::size_t>(payload_size));
  if (load32(bytes.data() + 36) != crc32(payload)) {
    throw std::runtime_error("snapshot payload checksum mismatch");
  }

  Snapshot snapshot;
  snapshot.last_local_sequence = load64(bytes.data() + 8);
  snapshot.latest_quotes.resize(static_cast<std::size_t>(quote_count));
  std::uint32_t previous_instrument = 0;
  for (std::size_t i = 0; i < snapshot.latest_quotes.size(); ++i) {
    auto& event = snapshot.latest_quotes[i];
    std::memcpy(&event, bytes.data() + kSnapshotHeaderSize +
                            i * sizeof(MarketEvent),
                sizeof(event));
    if (event.kind != EventKind::Quote ||
        event.local_sequence > snapshot.last_local_sequence ||
        (i > 0 && event.instrument_id <= previous_instrument)) {
      throw std::runtime_error("invalid snapshot quote ordering or sequence");
    }
    previous_instrument = event.instrument_id;
  }
  return snapshot;
}

ReplayResult AsyncJournal::replay(const std::filesystem::path& journal_path,
                                  std::uint64_t from_sequence,
                                  const Snapshot* snapshot) {
  ReplayResult result;
  QuoteMap latest_quotes;
  if (snapshot != nullptr) {
    if (from_sequence != 0 &&
        from_sequence <= snapshot->last_local_sequence) {
      throw std::invalid_argument("replay sequence overlaps snapshot");
    }
    if (from_sequence == 0) {
      if (snapshot->last_local_sequence ==
          std::numeric_limits<std::uint64_t>::max()) {
        throw std::overflow_error("replay sequence exhausted");
      }
      from_sequence = snapshot->last_local_sequence + 1;
    }
    for (const auto& event : snapshot->latest_quotes) {
      latest_quotes[event.instrument_id] = event;
    }
  } else if (from_sequence == 0) {
    from_sequence = 1;
  }
  result.from_sequence = from_sequence;

  auto scanned = scan_journal(journal_path, true);
  result.recovery = scanned.report;
  if (result.recovery.status == RecoveryStatus::IoError) {
    throw std::runtime_error("unable to replay journal: " +
                             journal_path.string());
  }
  for (const auto& event : scanned.events) {
    if (event.local_sequence < from_sequence) {
      continue;
    }
    if (from_sequence != 1) {
      result.events.push_back(event);
    }
    if (event.kind == EventKind::Quote) {
      latest_quotes[event.instrument_id] = event;
    }
  }
  if (from_sequence == 1) {
    result.events = std::move(scanned.events);
  }
  result.latest_quotes = quote_vector(latest_quotes);
  return result;
}

}  // namespace md
