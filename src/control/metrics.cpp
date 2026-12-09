#include "market/control/metrics.h"

#include <bit>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstring>
#include <limits>
#include <string_view>
#include <utility>

#if defined(__linux__)
#include <fcntl.h>
#include <unistd.h>
#endif

namespace md::control {
namespace {

template <typename T>
void atomic_max(std::atomic<T>& target, T value) noexcept {
  T current = target.load(std::memory_order_relaxed);
  while (current < value &&
         !target.compare_exchange_weak(current, value, std::memory_order_relaxed)) {
  }
}

bool permission_error(int error) noexcept { return error == EACCES || error == EPERM; }

#if defined(__linux__)
bool read_file(const std::string& path, char* buffer, std::size_t capacity,
               std::size_t& size, ProcError& error) {
  const int descriptor = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (descriptor < 0) {
    error.code = permission_error(errno) ? ProcErrorCode::PermissionDenied
                                         : ProcErrorCode::OpenFailed;
    error.system_errno = errno;
    error.message = "cannot open " + path + ": " + std::strerror(errno);
    return false;
  }

  size = 0;
  for (;;) {
    const ssize_t count = ::read(descriptor, buffer + size, capacity - 1 - size);
    if (count > 0) {
      size += static_cast<std::size_t>(count);
      if (size == capacity - 1) {
        break;
      }
      continue;
    }
    if (count == 0) {
      break;
    }
    if (errno == EINTR) {
      continue;
    }
    const int saved_errno = errno;
    ::close(descriptor);
    error.code = permission_error(saved_errno) ? ProcErrorCode::PermissionDenied
                                               : ProcErrorCode::ReadFailed;
    error.system_errno = saved_errno;
    error.message = "cannot read " + path + ": " + std::strerror(saved_errno);
    return false;
  }
  ::close(descriptor);
  buffer[size] = '\0';
  return true;
}

bool parse_integer(std::string_view text, std::int64_t& value) noexcept {
  const char* const begin = text.data();
  const char* const end = begin + text.size();
  const auto parsed = std::from_chars(begin, end, value);
  return parsed.ec == std::errc{} && parsed.ptr == end;
}

bool parse_status_value(std::string_view content, std::string_view key,
                        std::uint64_t& value) noexcept {
  std::size_t offset = 0;
  while (offset < content.size()) {
    const std::size_t newline = content.find('\n', offset);
    const std::size_t end = newline == std::string_view::npos ? content.size() : newline;
    const std::string_view line = content.substr(offset, end - offset);
    if (line.starts_with(key)) {
      std::string_view number = line.substr(key.size());
      while (!number.empty() && (number.front() == ' ' || number.front() == '\t')) {
        number.remove_prefix(1);
      }
      std::size_t length = 0;
      while (length < number.size() && number[length] >= '0' && number[length] <= '9') {
        ++length;
      }
      number = number.substr(0, length);
      const char* const begin = number.data();
      const auto parsed = std::from_chars(begin, begin + number.size(), value);
      return !number.empty() && parsed.ec == std::errc{} &&
             parsed.ptr == begin + number.size();
    }
    if (newline == std::string_view::npos) {
      break;
    }
    offset = newline + 1;
  }
  return false;
}
#endif

}  // namespace

Metrics::Metrics() noexcept {
  // atomic 成员默认构造不保证清零，显式初始化所有延迟桶。
  for (auto& segment : latency_segments_) {
    for (auto& bucket : segment.buckets) {
      bucket.store(0, std::memory_order_relaxed);
    }
    segment.samples.store(0, std::memory_order_relaxed);
    segment.max.store(0, std::memory_order_relaxed);
  }
}

bool Metrics::record_received(SourceId source_id, std::uint64_t count) noexcept {
  if (source_id >= sources_.size()) {
    return false;
  }
  sources_[source_id].received.fetch_add(count, std::memory_order_relaxed);
  received_.fetch_add(count, std::memory_order_relaxed);
  return true;
}

bool Metrics::record_dispatched(ConsumerId consumer_id, std::uint64_t count) noexcept {
  if (consumer_id >= consumers_.size()) {
    return false;
  }
  consumers_[consumer_id].dispatched.fetch_add(count, std::memory_order_relaxed);
  dispatched_.fetch_add(count, std::memory_order_relaxed);
  return true;
}

bool Metrics::record_dropped(ConsumerId consumer_id, std::uint64_t count) noexcept {
  if (consumer_id >= consumers_.size()) {
    return false;
  }
  consumers_[consumer_id].dropped.fetch_add(count, std::memory_order_relaxed);
  dropped_.fetch_add(count, std::memory_order_relaxed);
  return true;
}

bool Metrics::record_gap(SourceId source_id, std::uint64_t count) noexcept {
  if (source_id >= sources_.size()) {
    return false;
  }
  sources_[source_id].gaps.fetch_add(count, std::memory_order_relaxed);
  gaps_.fetch_add(count, std::memory_order_relaxed);
  return true;
}

bool Metrics::record_overrun(ConsumerId consumer_id, std::uint64_t count) noexcept {
  if (consumer_id >= consumers_.size()) {
    return false;
  }
  consumers_[consumer_id].overruns.fetch_add(count, std::memory_order_relaxed);
  overruns_.fetch_add(count, std::memory_order_relaxed);
  return true;
}

bool Metrics::record_queue_highwater(ConsumerId consumer_id,
                                     std::uint32_t depth) noexcept {
  if (consumer_id >= consumers_.size()) {
    return false;
  }
  atomic_max(consumers_[consumer_id].queue_highwater, depth);
  atomic_max(queue_highwater_, depth);
  return true;
}

bool Metrics::set_consumer_state(ConsumerId consumer_id, ConsumerState state) noexcept {
  if (consumer_id >= consumers_.size()) {
    return false;
  }
  consumers_[consumer_id].state.store(static_cast<std::uint8_t>(state),
                                      std::memory_order_release);
  return true;
}

bool Metrics::record_source_failover(SourceId source_id, std::uint64_t count) noexcept {
  if (source_id >= sources_.size()) {
    return false;
  }
  sources_[source_id].failovers.fetch_add(count, std::memory_order_relaxed);
  failovers_.fetch_add(count, std::memory_order_relaxed);
  return true;
}

std::size_t Metrics::latency_bucket(std::int64_t latency_ns) noexcept {
  const auto value = static_cast<std::uint64_t>(latency_ns);
  if (value < kExactLatencyNs) {
    return static_cast<std::size_t>(value);
  }
  const auto floor_log = static_cast<std::size_t>(std::bit_width(value) - 1);
  return kExactLatencyNs + floor_log - 12U;
}

std::int64_t Metrics::bucket_upper_bound(std::size_t bucket) noexcept {
  if (bucket < kExactLatencyNs) {
    return static_cast<std::int64_t>(bucket);
  }
  const std::size_t exponent = bucket - kExactLatencyNs + 12U;
  if (exponent >= 62U) {
    return std::numeric_limits<std::int64_t>::max();
  }
  const auto upper = (std::uint64_t{1} << (exponent + 1U)) - 1U;
  return static_cast<std::int64_t>(upper);
}

void Metrics::record_latency_segment(LatencySegment segment,
                                     std::int64_t latency_ns) noexcept {
  if (latency_ns < 0) {
    return;
  }
  const auto index = static_cast<std::size_t>(segment);
  if (index >= latency_segments_.size()) {
    return;
  }
  auto& counters = latency_segments_[index];
  counters.buckets[latency_bucket(latency_ns)].fetch_add(1, std::memory_order_relaxed);
  counters.samples.fetch_add(1, std::memory_order_relaxed);
  atomic_max(counters.max, latency_ns);
}

void Metrics::record_latency_ns(std::int64_t latency_ns) noexcept {
  record_latency_segment(LatencySegment::Delivery, latency_ns);
}

void Metrics::record_latency_breakdown(std::int64_t ingest_ns,
                                       std::int64_t dispatch_ns,
                                       std::int64_t delivery_ns,
                                       std::int64_t end_to_end_ns) noexcept {
  record_latency_segment(LatencySegment::Ingest, ingest_ns);
  record_latency_segment(LatencySegment::Dispatch, dispatch_ns);
  record_latency_segment(LatencySegment::Delivery, delivery_ns);
  record_latency_segment(LatencySegment::EndToEnd, end_to_end_ns);
}

std::int64_t Metrics::percentile(
    const std::array<std::uint64_t, kLatencyBuckets>& buckets,
    std::uint64_t samples, std::uint64_t per_mille) noexcept {
  if (samples == 0) {
    return 0;
  }
  const std::uint64_t rank = (samples / 1000U) * per_mille +
                             ((samples % 1000U) * per_mille + 999U) / 1000U;
  std::uint64_t cumulative = 0;
  std::size_t last_nonempty = 0;
  for (std::size_t index = 0; index < buckets.size(); ++index) {
    if (buckets[index] != 0) {
      last_nonempty = index;
    }
    cumulative += buckets[index];
    if (cumulative >= rank) {
      return bucket_upper_bound(index);
    }
  }
  return bucket_upper_bound(last_nonempty);
}

MetricsSnapshot Metrics::snapshot() const {
  const auto now = std::chrono::steady_clock::now().time_since_epoch();
  const auto nanoseconds =
      std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
  return snapshot_at(nanoseconds > 0 ? static_cast<std::uint64_t>(nanoseconds) : 0);
}

MetricsSnapshot Metrics::snapshot_at(std::uint64_t now_ns) const {
  std::lock_guard<std::mutex> lock(snapshot_mutex_);
  MetricsSnapshot result{};
  result.timestamp_ns = now_ns;
  result.counters.received = received_.load(std::memory_order_acquire);
  result.counters.dispatched = dispatched_.load(std::memory_order_acquire);
  result.counters.dropped = dropped_.load(std::memory_order_acquire);
  result.counters.gaps = gaps_.load(std::memory_order_acquire);
  result.counters.overruns = overruns_.load(std::memory_order_acquire);
  result.counters.source_failovers = failovers_.load(std::memory_order_acquire);
  result.counters.queue_highwater = queue_highwater_.load(std::memory_order_acquire);

  for (std::size_t index = 0; index < sources_.size(); ++index) {
    result.sources[index].received = sources_[index].received.load(std::memory_order_relaxed);
    result.sources[index].gaps = sources_[index].gaps.load(std::memory_order_relaxed);
    result.sources[index].failovers = sources_[index].failovers.load(std::memory_order_relaxed);
  }
  for (std::size_t index = 0; index < consumers_.size(); ++index) {
    result.consumers[index].dispatched =
        consumers_[index].dispatched.load(std::memory_order_relaxed);
    result.consumers[index].dropped = consumers_[index].dropped.load(std::memory_order_relaxed);
    result.consumers[index].overruns = consumers_[index].overruns.load(std::memory_order_relaxed);
    result.consumers[index].queue_highwater =
        consumers_[index].queue_highwater.load(std::memory_order_relaxed);
    result.consumers[index].state =
        static_cast<ConsumerState>(consumers_[index].state.load(std::memory_order_acquire));
  }

  std::array<std::uint64_t, kLatencyBuckets> histogram{};
  for (std::size_t segment = 0; segment < latency_segments_.size(); ++segment) {
    const auto& counters = latency_segments_[segment];
    histogram.fill(0);
    for (std::size_t index = 0; index < histogram.size(); ++index) {
      histogram[index] = counters.buckets[index].load(std::memory_order_relaxed);
    }
    auto& snapshot = result.latency_segments[segment];
    snapshot.samples = counters.samples.load(std::memory_order_relaxed);
    snapshot.p50_ns = percentile(histogram, snapshot.samples, 500);
    snapshot.p99_ns = percentile(histogram, snapshot.samples, 990);
    snapshot.p999_ns = percentile(histogram, snapshot.samples, 999);
    snapshot.max_ns = counters.max.load(std::memory_order_relaxed);
  }
  result.latency = result.latency_segments[static_cast<std::size_t>(LatencySegment::Delivery)];

  if (snapshot_initialized_ && now_ns > last_snapshot_ns_) {
    result.elapsed_ns = now_ns - last_snapshot_ns_;
    const double seconds = static_cast<double>(result.elapsed_ns) / 1000000000.0;
    result.received_per_second =
        static_cast<double>(result.counters.received - last_received_) / seconds;
    result.dispatched_per_second =
        static_cast<double>(result.counters.dispatched - last_dispatched_) / seconds;
    last_snapshot_ns_ = now_ns;
    last_received_ = result.counters.received;
    last_dispatched_ = result.counters.dispatched;
  } else if (!snapshot_initialized_) {
    snapshot_initialized_ = true;
    last_snapshot_ns_ = now_ns;
    last_received_ = result.counters.received;
    last_dispatched_ = result.counters.dispatched;
  }
  return result;
}

ProcSelfSampler::ProcSelfSampler()
    : stat_path_("/proc/self/stat"), status_path_("/proc/self/status") {}

ProcSelfSampler::ProcSelfSampler(std::string stat_path, std::string status_path)
    : stat_path_(std::move(stat_path)), status_path_(std::move(status_path)) {}

bool ProcSelfSampler::sample(ProcSample& sample, ProcError& error) const {
  error = ProcError{};
#if defined(__linux__)
  std::array<char, 4096> stat_buffer{};
  std::size_t stat_size = 0;
  if (!read_file(stat_path_, stat_buffer.data(), stat_buffer.size(), stat_size, error)) {
    return false;
  }

  const std::string_view stat(stat_buffer.data(), stat_size);
  const std::size_t closing_parenthesis = stat.rfind(')');
  if (closing_parenthesis == std::string_view::npos) {
    error.code = ProcErrorCode::ParseFailed;
    error.message = "cannot parse process name in " + stat_path_;
    return false;
  }

  std::int64_t rss_pages = 0;
  std::size_t cursor = closing_parenthesis + 1;
  bool found_rss = false;
  for (int field = 3; field <= 24; ++field) {
    while (cursor < stat.size() && stat[cursor] == ' ') {
      ++cursor;
    }
    const std::size_t end = stat.find(' ', cursor);
    const std::size_t token_end = end == std::string_view::npos ? stat.size() : end;
    if (field == 24) {
      found_rss = parse_integer(stat.substr(cursor, token_end - cursor), rss_pages);
      break;
    }
    if (end == std::string_view::npos) {
      break;
    }
    cursor = end + 1;
  }
  const long page_size = ::sysconf(_SC_PAGESIZE);
  if (!found_rss || rss_pages < 0 || page_size <= 0) {
    error.code = ProcErrorCode::ParseFailed;
    error.message = "cannot parse resident pages in " + stat_path_;
    return false;
  }
  const auto pages = static_cast<std::uint64_t>(rss_pages);
  const auto bytes_per_page = static_cast<std::uint64_t>(page_size);
  if (pages > std::numeric_limits<std::uint64_t>::max() / bytes_per_page) {
    error.code = ProcErrorCode::ParseFailed;
    error.message = "resident memory overflows byte counter";
    return false;
  }
  sample.rss_bytes = pages * bytes_per_page;

  std::array<char, 16384> status_buffer{};
  std::size_t status_size = 0;
  if (!read_file(status_path_, status_buffer.data(), status_buffer.size(), status_size,
                 error)) {
    return false;
  }
  const std::string_view status(status_buffer.data(), status_size);
  if (!parse_status_value(status, "voluntary_ctxt_switches:",
                          sample.voluntary_context_switches) ||
      !parse_status_value(status, "nonvoluntary_ctxt_switches:",
                          sample.nonvoluntary_context_switches)) {
    error.code = ProcErrorCode::ParseFailed;
    error.message = "cannot parse context switches in " + status_path_;
    return false;
  }
  return true;
#else
  (void)sample;
  error.code = ProcErrorCode::Unsupported;
  error.message = "self proc sampling is supported only on Linux";
  return false;
#endif
}

}  // namespace md::control
