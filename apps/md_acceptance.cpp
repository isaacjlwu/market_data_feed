#include "market/control/alerts.h"
#include "market/control/metrics.h"
#include "market/distribution/dispatcher.h"
#include "market/distribution/runtime_tuning.h"
#include "market/distribution/shm_channel.h"
#include "market/distribution/timestamp.h"
#include "market/ingest/source_manager.h"
#include "market/preprocess/core.h"
#include "market/storage/journal.h"
#include "market/storage/recovery.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <new>
#include <numeric>
#include <sched.h>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#if defined(__x86_64__) || defined(__i386__)
#include <x86intrin.h>
#endif

namespace {

using md::MarketEvent;
using Clock = std::chrono::steady_clock;

void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
  _mm_pause();
#else
  std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

// 未指定绑核时的哨兵值：线程保持/恢复全核亲和性。
constexpr unsigned int kNoCpu = std::numeric_limits<unsigned int>::max();

struct Options {
  bool smoke{false};
  std::string scenario{"all"};
  std::string output;
  std::uint64_t messages{1000000};
  std::uint64_t warmup{100000};
  unsigned int rounds{5};
  std::uint64_t jitter_seconds{1800};
  std::uint64_t steady_seconds{3600};
  std::uint64_t storm_seconds{60};
  unsigned int cpu{kNoCpu};
  unsigned int consumer_cpu{kNoCpu};
  int rt_priority{0};
  bool lock_memory{false};
};

struct Stats {
  std::uint64_t samples{0};
  double p50{0};
  double p99{0};
  double p999{0};
  double max{0};
  double mean{0};
  double stddev{0};
};

struct RunResult {
  Stats latency{};
  double throughput{0};
  std::uint64_t published{0};
  std::uint64_t consumed{0};
  std::uint64_t dropped{0};
  std::uint64_t skipped{0};
  std::uint64_t stale{0};
  std::uint64_t order_errors{0};
  std::uint64_t elapsed_ns{0};
  unsigned int consumers{0};
};

Options parse_options(int argc, char** argv) {
  Options options;
  for (int index = 1; index < argc; ++index) {
    const std::string argument = argv[index];
    const auto next = [&]() -> std::string {
      if (++index >= argc) throw std::invalid_argument("missing value for " + argument);
      return argv[index];
    };
    if (argument == "--smoke") {
      options.smoke = true;
      options.messages = 10000;
      options.warmup = 1000;
      options.rounds = 1;
      options.jitter_seconds = 2;
      options.steady_seconds = 2;
      options.storm_seconds = 1;
    } else if (argument == "--scenario") {
      options.scenario = next();
    } else if (argument == "--output") {
      options.output = next();
    } else if (argument == "--messages") {
      options.messages = std::stoull(next());
    } else if (argument == "--rounds") {
      options.rounds = static_cast<unsigned int>(std::stoul(next()));
    } else if (argument == "--jitter-seconds") {
      options.jitter_seconds = std::stoull(next());
    } else if (argument == "--steady-seconds") {
      options.steady_seconds = std::stoull(next());
    } else if (argument == "--storm-seconds") {
      options.storm_seconds = std::stoull(next());
    } else if (argument == "--cpu") {
      options.cpu = static_cast<unsigned int>(std::stoul(next()));
    } else if (argument == "--consumer-cpu") {
      options.consumer_cpu = static_cast<unsigned int>(std::stoul(next()));
    } else if (argument == "--rt") {
      options.rt_priority = std::stoi(next());
    } else if (argument == "--mlock") {
      options.lock_memory = true;
    } else {
      throw std::invalid_argument("unknown argument: " + argument);
    }
  }
  if (options.messages == 0 || options.rounds == 0) {
    throw std::invalid_argument("messages and rounds must be positive");
  }
  if (options.rt_priority < 0 || options.rt_priority > 99) {
    throw std::invalid_argument("--rt priority must be in [1, 99]");
  }
  if (options.rt_priority > 0 && options.cpu == kNoCpu) {
    throw std::invalid_argument(
        "--rt requires --cpu so the realtime producer cannot starve other threads");
  }
  return options;
}

long online_cpus() {
  const long count = ::sysconf(_SC_NPROCESSORS_ONLN);
  return count > 0 ? count : 0;
}

void restore_full_affinity() {
  const long count = online_cpus();
  if (count == 0) return;
  cpu_set_t set;
  CPU_ZERO(&set);
  for (unsigned int cpu = 0; cpu < static_cast<unsigned int>(count); ++cpu) {
    CPU_SET(cpu, &set);
  }
  if (::sched_setaffinity(0, sizeof(set), &set) != 0) {
    std::cerr << "warning: restore affinity failed: " << std::strerror(errno) << '\n';
  }
}

// 新建线程会继承创建者的亲和性；cpu 为 kNoCpu 时显式恢复全核，避免所有消费者
// 都挤在生产者核上。目标核不在线时同样回退，不中断测量。
bool pin_thread(unsigned int cpu, const char* role) {
  if (cpu == kNoCpu || static_cast<long>(cpu) >= online_cpus()) {
    restore_full_affinity();
    return false;
  }
  const auto result = md::distribution::pin_current_thread(cpu);
  if (!result.applied) {
    std::cerr << "warning: cannot pin " << role << " to cpu" << cpu << ": " << result.error
              << '\n';
    return false;
  }
  return true;
}

// 仅在完全没有并发线程的场景（内部分发延迟）使用，作用域结束即恢复 SCHED_OTHER。
class FifoScope {
 public:
  explicit FifoScope(int priority) {
    if (priority <= 0) return;
    const auto result = md::distribution::set_current_thread_fifo(priority);
    if (!result.applied) {
      std::cerr << "warning: SCHED_FIFO " << priority << " unavailable: " << result.error
                << '\n';
      return;
    }
    active_ = true;
  }
  ~FifoScope() {
    if (!active_) return;
    sched_param parameter{};
    ::sched_setscheduler(0, SCHED_OTHER, &parameter);
  }
  FifoScope(const FifoScope&) = delete;
  FifoScope& operator=(const FifoScope&) = delete;

 private:
  bool active_{false};
};

MarketEvent make_event(std::uint64_t sequence) {
  MarketEvent event;
  event.kind = md::EventKind::Trade;
  event.continuity = md::Continuity::Strict;
  event.instrument_id = 1;
  event.channel_id = 1;
  event.source_id = 1;
  event.local_sequence = sequence;
  event.source_sequence = static_cast<std::int64_t>(sequence);
  event.exchange_time_ns = 1700000000000000000LL + static_cast<std::int64_t>(sequence);
  event.receive_time_ns = event.exchange_time_ns;
  event.price_scale = 10000;
  event.quantity_scale = 1;
  event.amount_scale = 1;
  event.trade_price = 100000 + static_cast<std::int64_t>(sequence % 100);
  event.trade_quantity = 10;
  return event;
}

Stats exact_stats(std::vector<double>& values, std::uint64_t count, double mean, double m2) {
  Stats result;
  result.samples = count;
  result.mean = mean;
  result.stddev = count > 1 ? std::sqrt(m2 / static_cast<double>(count - 1)) : 0;
  if (values.empty()) return result;
  std::sort(values.begin(), values.end());
  const auto percentile = [&](double probability) {
    const auto rank = static_cast<std::size_t>(
        std::ceil(probability * static_cast<double>(values.size())));
    return values[std::max<std::size_t>(rank, 1) - 1];
  };
  result.p50 = percentile(0.50);
  result.p99 = percentile(0.99);
  result.p999 = percentile(0.999);
  result.max = values.back();
  return result;
}

Stats histogram_stats(const md::control::Metrics& metrics, std::uint64_t count,
                      double mean, double m2) {
  const auto snapshot = metrics.snapshot();
  Stats result;
  result.samples = count;
  result.p50 = static_cast<double>(snapshot.latency.p50_ns);
  result.p99 = static_cast<double>(snapshot.latency.p99_ns);
  result.p999 = static_cast<double>(snapshot.latency.p999_ns);
  result.max = static_cast<double>(snapshot.latency.max_ns);
  result.mean = mean;
  result.stddev = count > 1 ? std::sqrt(m2 / static_cast<double>(count - 1)) : 0;
  return result;
}

md::distribution::RouteDefinition routes_for(unsigned int consumers) {
  md::distribution::RouteDefinition routes;
  routes.limits.max_instrument_id = 1;
  routes.subscriptions.resize(consumers);
  return routes;
}

// store_ 容量按消息总量配置，避免高频发布时槽位太少、消息在被消费前就被覆盖；
// 下限保持原有的 65536，防止消息量小的场景反而把容量缩小；上限避免超大消息量
// （如 jitter 场景按 50 万条/秒跑 30 分钟）一次分配数十 GB 内存。
constexpr std::uint64_t kMinMessageCapacity = 1U << 16;
constexpr std::uint64_t kMaxMessageCapacity = 1U << 20;

std::size_t message_capacity_for(std::uint64_t messages) {
  return static_cast<std::size_t>(
      std::clamp<std::uint64_t>(messages, kMinMessageCapacity, kMaxMessageCapacity));
}

RunResult run_distribution(std::uint64_t messages, unsigned int consumer_count,
                           std::uint64_t target_rate, bool exact_latency,
                           std::uint64_t warmup = 10000,
                           unsigned int consumer_cpu = kNoCpu) {
  if (consumer_count == 0 || consumer_count > 20) {
    throw std::invalid_argument("consumer count must be in [1, 20]");
  }
  md::distribution::DispatcherOptions options;
  options.message_capacity = message_capacity_for(messages);
  options.consumer_capacity = 1024;
  md::distribution::LowLatencyDispatcher dispatcher(routes_for(consumer_count), options);
  md::control::Metrics metrics;

  struct ConsumerData {
    std::vector<double> samples;
    std::uint64_t consumed{0};
    std::uint64_t skipped{0};
    std::uint64_t stale{0};
    std::uint64_t previous_sequence{0};
    std::uint64_t order_errors{0};
    double mean{0};
    double m2{0};
  };
  std::vector<ConsumerData> data(consumer_count);
  if (exact_latency) {
    for (auto& item : data) {
      item.samples.resize(static_cast<std::size_t>(messages));
      std::fill(item.samples.begin(), item.samples.end(), 0.0);
      item.samples.clear();
    }
  }
  std::atomic<bool> start{false};
  std::atomic<bool> measuring{false};
  std::atomic<bool> published{false};
  std::vector<std::thread> threads;
  threads.reserve(consumer_count);
  for (unsigned int id = 0; id < consumer_count; ++id) {
    threads.emplace_back([&, id] {
      pin_thread(consumer_cpu == kNoCpu ? kNoCpu : consumer_cpu + id, "consumer");
      auto& local = data[id];
      while (!start.load(std::memory_order_acquire)) cpu_relax();
      for (;;) {
        MarketEvent event;
        const auto result = dispatcher.consume(id, event);
        if (result.status == md::distribution::ConsumeStatus::Ready) {
          if (event.local_sequence > warmup) {
            if (local.previous_sequence != 0 &&
                event.local_sequence <= local.previous_sequence) {
              ++local.order_errors;
            }
            local.previous_sequence = event.local_sequence;
            const double latency = static_cast<double>(event.consume_time_ns - event.dispatch_time_ns);
            ++local.consumed;
            local.skipped += result.skipped;
            const double delta = latency - local.mean;
            local.mean += delta / static_cast<double>(local.consumed);
            local.m2 += delta * (latency - local.mean);
            if (exact_latency) {
              local.samples.push_back(latency);
            } else {
              metrics.record_latency_ns(static_cast<std::int64_t>(latency));
            }
            metrics.record_dispatched(static_cast<md::control::ConsumerId>(id));
          }
        } else if (result.status == md::distribution::ConsumeStatus::Stale) {
          if (!measuring.load(std::memory_order_acquire)) continue;
          ++local.stale;
          local.skipped += result.skipped;
        } else if (published.load(std::memory_order_acquire) &&
                   dispatcher.consumer_stats(id).pending == 0) {
          break;
        } else {
          cpu_relax();
        }
      }
    });
  }

  start.store(true, std::memory_order_release);
  for (std::uint64_t sequence = 1; sequence <= warmup; ++sequence) {
    dispatcher.publish(make_event(sequence));
  }
  for (unsigned int id = 0; id < consumer_count; ++id) {
    for (;;) {
      const auto stats = dispatcher.consumer_stats(id);
      if (stats.consumed + stats.stale + stats.gap_dropped >= warmup) break;
      cpu_relax();
    }
  }
  measuring.store(true, std::memory_order_release);
  const auto begin = Clock::now();
  const double interval_ns = target_rate == 0 ? 0.0 : 1e9 / static_cast<double>(target_rate);
  for (std::uint64_t sequence = warmup + 1; sequence <= warmup + messages; ++sequence) {
    if (target_rate != 0) {
      const auto due = begin + std::chrono::nanoseconds(
          static_cast<std::uint64_t>(static_cast<double>(sequence - warmup - 1) * interval_ns));
      while (Clock::now() < due) {
        cpu_relax();
      }
    }
    dispatcher.publish(make_event(sequence));
  }
  const auto end = Clock::now();
  published.store(true, std::memory_order_release);
  for (auto& thread : threads) thread.join();

  RunResult result;
  result.consumers = consumer_count;
  result.published = dispatcher.stats().published - warmup;
  result.elapsed_ns = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(end - begin).count());
  result.throughput = result.elapsed_ns == 0 ? 0.0 :
      static_cast<double>(messages) * 1e9 / static_cast<double>(result.elapsed_ns);
  std::uint64_t total = 0;
  double mean = 0;
  double m2 = 0;
  std::vector<double> all_samples;
  if (exact_latency) {
    std::uint64_t total_samples = 0;
    for (const auto& item : data) total_samples += item.samples.size();
    all_samples.reserve(static_cast<std::size_t>(total_samples));
  }
  for (const auto& item : data) {
    result.consumed += item.consumed;
    result.skipped += item.skipped;
    result.stale += item.stale;
    result.order_errors += item.order_errors;
    if (item.consumed != 0) {
      const auto old_total = total;
      total += item.consumed;
      const double delta = item.mean - mean;
      mean += delta * static_cast<double>(item.consumed) / static_cast<double>(total);
      m2 += item.m2 + delta * delta * static_cast<double>(old_total) *
            static_cast<double>(item.consumed) / static_cast<double>(total);
      if (exact_latency) {
        all_samples.insert(all_samples.end(), item.samples.begin(), item.samples.end());
      }
    }
  }
  result.dropped = result.published * result.consumers - result.consumed;
  result.latency = exact_latency ? exact_stats(all_samples, total, mean, m2)
                                 : histogram_stats(metrics, total, mean, m2);
  return result;
}

Stats measure_internal(const Options& options) {
  // 该场景没有任何并发线程，实时优先级不会饿死其他线程。
  const FifoScope fifo(options.rt_priority);
  md::distribution::DispatcherOptions dispatcher_options;
  dispatcher_options.message_capacity = message_capacity_for(options.messages);
  md::distribution::LowLatencyDispatcher dispatcher(routes_for(1), dispatcher_options);
  for (std::uint64_t index = 0; index < options.warmup; ++index) {
    dispatcher.publish(make_event(index + 1));
  }
  std::vector<double> samples(static_cast<std::size_t>(options.messages), 0.0);
  samples.clear();
  const auto& calibration = dispatcher.timestamps().calibration();
  if (!calibration.valid) throw std::runtime_error("invariant TSC calibration unavailable");
  double mean = 0;
  double m2 = 0;
  for (std::uint64_t index = 0; index < options.messages; ++index) {
    auto event = make_event(index + 1);
    const auto first = md::distribution::rdtscp();
    dispatcher.publish(event);
    const auto last = md::distribution::rdtscp();
    const double elapsed = static_cast<double>(last - first) * calibration.nanoseconds_per_tick;
    samples.push_back(elapsed);
    const double delta = elapsed - mean;
    mean += delta / static_cast<double>(index + 1);
    m2 += delta * (elapsed - mean);
  }
  return exact_stats(samples, options.messages, mean, m2);
}

struct ShmProcessState {
  std::atomic<std::uint64_t> acknowledged{0};
  std::atomic<std::uint64_t> errors{0};
  std::atomic<bool> failed{false};
};

Stats measure_shm(const Options& options) {
  const std::string name = "project1-acceptance-" + std::to_string(::getpid());
  md::distribution::ShmChannelWriter::unlink(name);
  md::distribution::ShmChannelWriter writer(name, 1024);
  md::distribution::TimestampSource timestamps;
  auto* state = static_cast<ShmProcessState*>(::mmap(
      nullptr, sizeof(ShmProcessState), PROT_READ | PROT_WRITE,
      MAP_SHARED | MAP_ANONYMOUS, -1, 0));
  if (state == MAP_FAILED) {
    throw std::system_error(errno, std::generic_category(), "mmap(SHM process state)");
  }
  new (state) ShmProcessState{};
  int result_pipe[2] = {-1, -1};
  if (::pipe(result_pipe) != 0) {
    const int error = errno;
    ::munmap(state, sizeof(ShmProcessState));
    throw std::system_error(error, std::generic_category(), "pipe(SHM result)");
  }

  const pid_t child = ::fork();
  if (child < 0) {
    const int error = errno;
    ::close(result_pipe[0]);
    ::close(result_pipe[1]);
    ::munmap(state, sizeof(ShmProcessState));
    throw std::system_error(error, std::generic_category(), "fork(SHM consumer)");
  }
  if (child == 0) {
    ::close(result_pipe[0]);
    // 子进程继承父进程的亲和性，必须显式放到另一核上，否则父子同核会互相拖慢。
    const unsigned int child_cpu =
        options.consumer_cpu != kNoCpu
            ? options.consumer_cpu
            : (options.cpu != kNoCpu ? options.cpu + 1 : kNoCpu);
    pin_thread(child_cpu, "SHM consumer");
    int exit_status = 0;
    try {
      md::distribution::ShmChannelReader reader(name);
      std::vector<double> samples(static_cast<std::size_t>(options.messages), 0.0);
      samples.clear();
      for (std::uint64_t sequence = 1;
           sequence <= options.warmup + options.messages; ++sequence) {
        for (;;) {
          MarketEvent event;
          const auto read = reader.read(event);
          if (read.status == md::distribution::ShmReadStatus::Empty) {
            cpu_relax();
            continue;
          }
          if (read.status != md::distribution::ShmReadStatus::Ok ||
              event.local_sequence != sequence) {
            state->errors.fetch_add(1, std::memory_order_relaxed);
            state->failed.store(true, std::memory_order_release);
            state->acknowledged.store(sequence, std::memory_order_release);
            throw std::runtime_error("SHM sequence/CRC errors detected");
          }
          if (sequence > options.warmup) {
            samples.push_back(
                static_cast<double>(timestamps.now_ns() - event.dispatch_time_ns));
          }
          state->acknowledged.store(sequence, std::memory_order_release);
          break;
        }
      }
      double mean = 0;
      double m2 = 0;
      for (std::size_t index = 0; index < samples.size(); ++index) {
        const double delta = samples[index] - mean;
        mean += delta / static_cast<double>(index + 1);
        m2 += delta * (samples[index] - mean);
      }
      const Stats stats = exact_stats(samples, options.messages, mean, m2);
      const auto* bytes = reinterpret_cast<const std::uint8_t*>(&stats);
      std::size_t written = 0;
      while (written < sizeof(stats)) {
        const auto count = ::write(result_pipe[1], bytes + written, sizeof(stats) - written);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) throw std::runtime_error("cannot return SHM child statistics");
        written += static_cast<std::size_t>(count);
      }
    } catch (...) {
      exit_status = 2;
      state->failed.store(true, std::memory_order_release);
      state->acknowledged.store(options.warmup + options.messages,
                                std::memory_order_release);
    }
    ::close(result_pipe[1]);
    ::_exit(exit_status);
  }

  ::close(result_pipe[1]);
  try {
    for (std::uint64_t sequence = 1;
         sequence <= options.warmup + options.messages; ++sequence) {
      auto event = make_event(sequence);
      event.dispatch_time_ns = timestamps.now_ns();
      if (!writer.publish(event)) throw std::runtime_error("SHM publish failed");
      while (state->acknowledged.load(std::memory_order_acquire) < sequence) {
        if (state->failed.load(std::memory_order_acquire)) {
          throw std::runtime_error("SHM child consumer failed");
        }
        cpu_relax();
      }
    }
  } catch (...) {
    ::kill(child, SIGKILL);
    int status = 0;
    while (::waitpid(child, &status, 0) < 0 && errno == EINTR) {}
    ::close(result_pipe[0]);
    ::munmap(state, sizeof(ShmProcessState));
    throw;
  }

  Stats stats;
  auto* bytes = reinterpret_cast<std::uint8_t*>(&stats);
  std::size_t received = 0;
  while (received < sizeof(stats)) {
    const auto count = ::read(result_pipe[0], bytes + received, sizeof(stats) - received);
    if (count < 0 && errno == EINTR) continue;
    if (count <= 0) {
      ::kill(child, SIGKILL);
      int status = 0;
      while (::waitpid(child, &status, 0) < 0 && errno == EINTR) {}
      ::close(result_pipe[0]);
      ::munmap(state, sizeof(ShmProcessState));
      throw std::runtime_error("cannot read SHM child statistics");
    }
    received += static_cast<std::size_t>(count);
  }
  ::close(result_pipe[0]);
  int child_status = 0;
  while (::waitpid(child, &child_status, 0) < 0) {
    if (errno != EINTR) {
      ::munmap(state, sizeof(ShmProcessState));
      throw std::system_error(errno, std::generic_category(), "waitpid(SHM consumer)");
    }
  }
  const std::uint64_t errors = state->errors.load(std::memory_order_acquire);
  ::munmap(state, sizeof(ShmProcessState));
  if (!WIFEXITED(child_status) || WEXITSTATUS(child_status) != 0 || errors != 0) {
    throw std::runtime_error("SHM child consumer failed");
  }
  return stats;
}

void print_stats(std::ostream& output, const Stats& stats) {
  output << "\"samples\":" << stats.samples << ",\"p50_ns\":" << stats.p50
         << ",\"p99_ns\":" << stats.p99 << ",\"p999_ns\":" << stats.p999
         << ",\"max_ns\":" << stats.max << ",\"mean_ns\":" << stats.mean
         << ",\"stddev_ns\":" << stats.stddev;
}

struct ScenarioResult {
  bool passed{false};
  std::string values;
};

Stats sample_stats(std::vector<double>& samples) {
  double mean = 0;
  double m2 = 0;
  for (std::size_t index = 0; index < samples.size(); ++index) {
    const double delta = samples[index] - mean;
    mean += delta / static_cast<double>(index + 1);
    m2 += delta * (samples[index] - mean);
  }
  return exact_stats(samples, static_cast<std::uint64_t>(samples.size()), mean, m2);
}

std::uint64_t scenario_messages(const Options& options, std::uint64_t smoke_cap) {
  return options.smoke ? std::min(options.messages, smoke_cap) : options.messages;
}

md::distribution::RouteDefinition instrument_routes(std::uint32_t instrument_id) {
  md::distribution::RouteDefinition routes;
  routes.limits.max_instrument_id = 2;
  routes.subscriptions.resize(1);
  routes.subscriptions[0].all_market = false;
  routes.subscriptions[0].instruments = {instrument_id};
  return routes;
}

struct AdapterLifecycle {
  std::uint64_t init{0};
  std::uint64_t start{0};
  std::uint64_t subscribe{0};
  std::uint64_t connect{0};
  std::uint64_t stop{0};
  std::size_t configured_instruments{0};
  std::size_t subscribed_instruments{0};
};

class MockSourceAdapter final : public md::ingest::ISourceAdapter {
 public:
  explicit MockSourceAdapter(std::shared_ptr<AdapterLifecycle> lifecycle)
      : lifecycle_(std::move(lifecycle)) {}

  md::Protocol protocol() const noexcept override { return md::Protocol::Custom; }

  bool init(const md::ingest::AdapterConfig& config) override {
    if (config.name.empty()) return false;
    lifecycle_->configured_instruments = config.instruments.size();
    ++lifecycle_->init;
    state_ = md::SessionState::Disconnected;
    return true;
  }

  bool start() override {
    ++lifecycle_->start;
    state_ = md::SessionState::Connecting;
    return true;
  }

  bool subscribe(const std::vector<std::uint32_t>& instruments) override {
    lifecycle_->subscribed_instruments = instruments.size();
    ++lifecycle_->subscribe;
    return true;
  }

  bool connect() override {
    ++lifecycle_->connect;
    state_ = md::SessionState::Streaming;
    return true;
  }

  void stop() noexcept override {
    ++lifecycle_->stop;
    state_ = md::SessionState::Closed;
  }

  md::SessionState state() const noexcept override { return state_; }
  std::string last_error() const override { return {}; }

 private:
  std::shared_ptr<AdapterLifecycle> lifecycle_;
  md::SessionState state_{md::SessionState::Disconnected};
};

class ScopedJournalFile {
 public:
  explicit ScopedJournalFile(std::filesystem::path path) : path_(std::move(path)) {
    std::error_code ignored;
    std::filesystem::remove(path_, ignored);
  }

  ~ScopedJournalFile() {
    std::error_code ignored;
    std::filesystem::remove(path_, ignored);
  }

  ScopedJournalFile(const ScopedJournalFile&) = delete;
  ScopedJournalFile& operator=(const ScopedJournalFile&) = delete;

 private:
  std::filesystem::path path_;
};

struct ThreadResourceSample {
  std::uint64_t cpu_ticks{0};
  std::uint64_t context_switches{0};
};

bool read_thread_resource(long thread_id, ThreadResourceSample& sample) {
  const std::string root = "/proc/self/task/" + std::to_string(thread_id);
  std::ifstream stat(root + "/stat");
  std::string line;
  if (!std::getline(stat, line)) return false;
  const auto command_end = line.rfind(')');
  if (command_end == std::string::npos) return false;
  std::istringstream fields(line.substr(command_end + 1));
  std::string state;
  if (!(fields >> state)) return false;
  std::uint64_t user_ticks = 0;
  std::uint64_t system_ticks = 0;
  for (int field = 4; field <= 15; ++field) {
    std::string token;
    if (!(fields >> token)) return false;
    if (field == 14 || field == 15) {
      std::istringstream value(token);
      std::uint64_t ticks = 0;
      if (!(value >> ticks)) return false;
      if (field == 14) {
        user_ticks = ticks;
      } else {
        system_ticks = ticks;
      }
    }
  }
  sample.cpu_ticks = user_ticks + system_ticks;

  std::ifstream status(root + "/status");
  bool voluntary_found = false;
  bool nonvoluntary_found = false;
  sample.context_switches = 0;
  std::string key;
  while (status >> key) {
    if (key == "voluntary_ctxt_switches:") {
      std::uint64_t value = 0;
      if (!(status >> value)) return false;
      sample.context_switches += value;
      voluntary_found = true;
    } else if (key == "nonvoluntary_ctxt_switches:") {
      std::uint64_t value = 0;
      if (!(status >> value)) return false;
      sample.context_switches += value;
      nonvoluntary_found = true;
    }
  }
  return voluntary_found && nonvoluntary_found;
}

MarketEvent make_field_event(std::uint64_t sequence) {
  auto event = make_event(sequence);
  event.protocol = md::Protocol::Ctp;
  event.session_state = md::SessionState::Streaming;
  event.flags = static_cast<std::uint16_t>(sequence % 8);
  event.session_id = 7000 + sequence % 3;
  event.price_scale = 100;
  event.quantity_scale = 10;
  event.amount_scale = 1000;
  event.last_price = 200000 + static_cast<std::int64_t>(sequence % 50);
  event.open_price = event.last_price - 10;
  event.high_price = event.last_price + 20;
  event.low_price = event.last_price - 20;
  event.pre_close_price = event.last_price - 5;
  event.upper_limit_price = event.last_price + 1000;
  event.lower_limit_price = event.last_price - 1000;
  event.total_volume = static_cast<std::int64_t>(sequence * 10);
  event.total_turnover = static_cast<std::int64_t>(sequence * 10000);
  event.open_interest = static_cast<std::int64_t>(sequence + 100);
  event.depth = static_cast<std::uint8_t>(md::kMaxDepth);
  event.side = md::Side::Buy;
  event.order_action = md::OrderAction::Execute;
  event.update_action = md::UpdateAction::Change;
  for (std::size_t index = 0; index < md::kMaxDepth; ++index) {
    const auto offset = static_cast<std::int64_t>(index);
    event.bid_prices[index] = event.last_price - offset;
    event.ask_prices[index] = event.last_price + offset + 1;
    event.bid_quantities[index] = offset + 1;
    event.ask_quantities[index] = offset + 2;
  }
  for (std::size_t index = 0; index < event.queue_volumes.size(); ++index) {
    event.queue_volumes[index] = static_cast<std::int64_t>(index + sequence % 5);
  }
  event.trade_quantity = 20;
  event.order_price = event.last_price + 1;
  event.order_quantity = 30;
  event.order_reference = sequence + 1000;
  event.new_order_reference = sequence + 2000;
  event.bid_order_reference = sequence + 3000;
  event.ask_order_reference = sequence + 4000;
  event.tracking_number = sequence + 5000;
  event.stock_locate = static_cast<std::uint16_t>(sequence % 1000);
  event.state_code = 'A';
  event.entry_type = 'T';
  event.flags_code[0] = 'f';
  event.flags_code[1] = 'l';
  event.flags_code[2] = 'a';
  event.flags_code[3] = 'g';
  return event;
}

// 完整链路延迟：receive -> preprocess -> dispatch -> consume。
// 记录接入、分发、投递和进程内端到端四段，全部使用同一进程内的单调时间戳。
ScenarioResult run_latency_breakdown(const Options& options) {
  const std::uint64_t warmup = options.warmup;
  const std::uint64_t messages = options.messages;
  md::distribution::DispatcherOptions dispatcher_options;
  dispatcher_options.message_capacity = message_capacity_for(warmup + messages);
  dispatcher_options.consumer_capacity = 1024;
  md::distribution::LowLatencyDispatcher dispatcher(routes_for(1), dispatcher_options);
  md::distribution::TimestampSource timestamps;
  md::control::Metrics metrics;
  md::preprocess::Preprocessor preprocessor;
  std::array<MarketEvent, 4> ready{};

  std::atomic<bool> publishing{true};
  std::uint64_t consumed = 0;
  std::uint64_t stale = 0;
  std::uint64_t order_errors = 0;
  std::uint64_t previous_sequence = 0;

  std::thread consumer([&] {
    pin_thread(options.consumer_cpu, "consumer");
    for (;;) {
      MarketEvent event;
      const auto result = dispatcher.consume(0, event);
      if (result.status == md::distribution::ConsumeStatus::Ready) {
        if (event.local_sequence <= warmup) {
          continue;
        }
        if (previous_sequence != 0 && event.local_sequence <= previous_sequence) {
          ++order_errors;
        }
        previous_sequence = event.local_sequence;
        ++consumed;
        metrics.record_latency_breakdown(
            event.preprocess_time_ns - event.receive_time_ns,
            event.dispatch_time_ns - event.preprocess_time_ns,
            event.consume_time_ns - event.dispatch_time_ns,
            event.consume_time_ns - event.receive_time_ns);
      } else if (result.status == md::distribution::ConsumeStatus::Stale) {
        ++stale;
      } else if (!publishing.load(std::memory_order_acquire) &&
                 dispatcher.consumer_stats(0).pending == 0) {
        break;
      } else {
        cpu_relax();
      }
    }
  });

  std::uint64_t preprocess_failures = 0;
  for (std::uint64_t sequence = 1; sequence <= warmup + messages; ++sequence) {
    auto event = make_event(sequence);
    // 用进程内时间覆盖交易所时间，得到可比较的接入/端到端延迟。
    event.receive_time_ns = timestamps.now_ns();
    const auto result = preprocessor.process(event, timestamps.now_ns(), ready);
    if (result.status != md::preprocess::ProcessStatus::Emitted || result.emitted == 0) {
      ++preprocess_failures;
      continue;
    }
    for (std::size_t index = 0; index < result.emitted; ++index) {
      // 保持队列不覆盖，测的是延迟而不是丢弃行为。
      while (dispatcher.consumer_stats(0).pending >= 64) {
        cpu_relax();
      }
      dispatcher.publish(ready[index]);
    }
  }
  publishing.store(false, std::memory_order_release);
  consumer.join();

  const auto snapshot = metrics.snapshot();
  const auto& segments = snapshot.latency_segments;
  const auto segment = [&](md::control::LatencySegment value) {
    return segments[static_cast<std::size_t>(value)];
  };
  const auto complete = [&](const md::control::LatencySnapshot& item) {
    return item.samples == messages;
  };

  ScenarioResult output;
  output.passed = consumed == messages && stale == 0 && order_errors == 0 &&
                  preprocess_failures == 0 &&
                  complete(segment(md::control::LatencySegment::Ingest)) &&
                  complete(segment(md::control::LatencySegment::Dispatch)) &&
                  complete(segment(md::control::LatencySegment::Delivery)) &&
                  complete(segment(md::control::LatencySegment::EndToEnd));

  std::ostringstream text;
  text << std::setprecision(12) << "\"warmup\":" << warmup << ",\"messages\":" << messages
       << ",\"consumed\":" << consumed << ",\"stale\":" << stale
       << ",\"order_errors\":" << order_errors
       << ",\"preprocess_failures\":" << preprocess_failures;
  const auto append = [&](const char* name, const md::control::LatencySnapshot& item) {
    text << ",\"" << name << "\":{\"samples\":" << item.samples
         << ",\"p50_ns\":" << item.p50_ns << ",\"p99_ns\":" << item.p99_ns
         << ",\"p999_ns\":" << item.p999_ns << ",\"max_ns\":" << item.max_ns << '}';
  };
  append("ingest", segment(md::control::LatencySegment::Ingest));
  append("dispatch", segment(md::control::LatencySegment::Dispatch));
  append("delivery", segment(md::control::LatencySegment::Delivery));
  append("end_to_end", segment(md::control::LatencySegment::EndToEnd));
  output.values = text.str();
  return output;
}

ScenarioResult run_slow_consumer(const Options& options) {
  const std::uint64_t messages = scenario_messages(options, 2000);
  constexpr std::uint64_t target_rate = 500000;
  const auto baseline = run_distribution(messages, 1, target_rate, true, 10000,
                                         options.consumer_cpu);

  md::distribution::DispatcherOptions dispatcher_options;
  dispatcher_options.message_capacity = message_capacity_for(options.messages);
  dispatcher_options.consumer_capacity = 64;
  md::distribution::LowLatencyDispatcher dispatcher(routes_for(2), dispatcher_options);

  struct ConsumerData {
    std::vector<double> samples;
    std::uint64_t consumed{0};
    std::uint64_t skipped{0};
    std::uint64_t stale{0};
    std::uint64_t order_errors{0};
    std::uint64_t previous_sequence{0};
  };
  ConsumerData normal;
  ConsumerData slow;
  normal.samples.resize(static_cast<std::size_t>(messages), 0.0);
  normal.samples.clear();
  std::atomic<bool> published{false};
  std::atomic<bool> release_slow{false};

  std::thread normal_thread([&] {
    pin_thread(options.consumer_cpu == kNoCpu ? kNoCpu : options.consumer_cpu,
               "slow-consumer normal");
    for (;;) {
      MarketEvent event;
      const auto result = dispatcher.consume(1, event);
      if (result.status == md::distribution::ConsumeStatus::Ready) {
        ++normal.consumed;
        normal.skipped += result.skipped;
        if (event.local_sequence != normal.previous_sequence + 1) ++normal.order_errors;
        normal.previous_sequence = event.local_sequence;
        normal.samples.push_back(
            static_cast<double>(event.consume_time_ns - event.dispatch_time_ns));
      } else if (result.status == md::distribution::ConsumeStatus::Stale) {
        ++normal.stale;
        normal.skipped += result.skipped;
      } else if (published.load(std::memory_order_acquire) &&
                 dispatcher.consumer_stats(1).pending == 0) {
        break;
      } else {
        cpu_relax();
      }
    }
  });
  std::thread slow_thread([&] {
    pin_thread(options.consumer_cpu == kNoCpu ? kNoCpu : options.consumer_cpu + 1,
               "slow-consumer slow");
    while (!release_slow.load(std::memory_order_acquire)) cpu_relax();
    for (;;) {
      MarketEvent event;
      const auto result = dispatcher.consume(0, event);
      if (result.status == md::distribution::ConsumeStatus::Ready) {
        ++slow.consumed;
        slow.skipped += result.skipped;
        if (slow.previous_sequence != 0 && event.local_sequence <= slow.previous_sequence) {
          ++slow.order_errors;
        }
        slow.previous_sequence = event.local_sequence;
      } else if (result.status == md::distribution::ConsumeStatus::Stale) {
        ++slow.stale;
        slow.skipped += result.skipped;
      } else if (dispatcher.consumer_stats(0).pending == 0) {
        break;
      }
    }
  });

  const auto begin = Clock::now();
  const double interval_ns = 1e9 / static_cast<double>(target_rate);
  for (std::uint64_t sequence = 1; sequence <= messages; ++sequence) {
    const auto due = begin + std::chrono::nanoseconds(static_cast<std::uint64_t>(
        static_cast<double>(sequence - 1) * interval_ns));
    while (Clock::now() < due) cpu_relax();
    while (dispatcher.consumer_stats(1).pending >= 16) cpu_relax();
    dispatcher.publish(make_event(sequence));
  }
  published.store(true, std::memory_order_release);
  normal_thread.join();
  release_slow.store(true, std::memory_order_release);
  slow_thread.join();

  auto normal_stats = sample_stats(normal.samples);
  const auto slow_queue = dispatcher.consumer_stats(0);
  const auto normal_queue = dispatcher.consumer_stats(1);
  const std::uint64_t slow_lost = messages - slow.consumed;
  const std::uint64_t normal_lost = messages - normal.consumed;
  const double p99_increase = baseline.latency.p99 == 0
                                  ? 0.0
                                  : (normal_stats.p99 - baseline.latency.p99) /
                                        baseline.latency.p99;
  ScenarioResult output;
  output.passed = baseline.dropped == 0 && baseline.stale == 0 &&
                  baseline.order_errors == 0 && normal_lost == 0 && normal.stale == 0 &&
                  normal.order_errors == 0 && normal_queue.dropped == 0 &&
                  slow.consumed != 0 && slow_lost != 0 && slow_queue.overruns != 0 &&
                  slow.order_errors == 0 && p99_increase < 0.10;
  std::ostringstream text;
  text << std::setprecision(12) << "\"published\":" << messages
       << ",\"slow_consumed\":" << slow.consumed << ",\"slow_lost\":" << slow_lost
       << ",\"slow_skipped\":" << slow.skipped << ",\"slow_stale\":" << slow.stale
       << ",\"slow_dropped\":" << slow_queue.dropped
       << ",\"slow_overruns\":" << slow_queue.overruns
       << ",\"normal_consumed\":" << normal.consumed
       << ",\"normal_lost\":" << normal_lost << ",\"normal_skipped\":" << normal.skipped
       << ",\"normal_stale\":" << normal.stale
       << ",\"normal_dropped\":" << normal_queue.dropped
       << ",\"normal_order_errors\":" << normal.order_errors
       << ",\"baseline_p99_ns\":" << baseline.latency.p99
       << ",\"normal_p99_ns\":" << normal_stats.p99
       << ",\"p99_increase_ratio\":" << p99_increase << ",\"baseline\":{";
  print_stats(text, baseline.latency);
  text << "},\"normal\":{";
  print_stats(text, normal_stats);
  text << "}";
  output.values = text.str();
  return output;
}

ScenarioResult run_hot_update(const Options& options) {
  const std::uint64_t messages = std::max<std::uint64_t>(
      64, scenario_messages(options, 2000));
  const std::uint64_t target_rate = options.smoke ? 100000 : 500000;
  md::distribution::DispatcherOptions dispatcher_options;
  dispatcher_options.message_capacity = message_capacity_for(options.messages);
  dispatcher_options.consumer_capacity = 1024;
  md::distribution::LowLatencyDispatcher dispatcher(instrument_routes(1),
                                                    dispatcher_options);
  struct Sample {
    std::uint64_t sequence;
    double latency;
  };
  std::vector<Sample> samples(static_cast<std::size_t>(messages), Sample{});
  samples.clear();
  std::atomic<std::uint64_t> published{0};
  std::atomic<bool> finished{false};
  std::uint64_t consumed = 0;
  std::uint64_t route_errors = 0;
  std::uint64_t order_errors = 0;
  std::uint64_t skipped = 0;
  std::uint64_t stale = 0;
  bool saw_instrument_one = false;
  bool saw_instrument_two = false;

  std::thread consumer([&] {
    pin_thread(options.consumer_cpu == kNoCpu ? kNoCpu : options.consumer_cpu,
               "hot-update consumer");
    std::uint64_t previous_sequence = 0;
    for (;;) {
      MarketEvent event;
      const auto result = dispatcher.consume(0, event);
      if (result.status == md::distribution::ConsumeStatus::Ready) {
        ++consumed;
        skipped += result.skipped;
        if (previous_sequence != 0 && event.local_sequence <= previous_sequence) {
          ++order_errors;
        }
        previous_sequence = event.local_sequence;
        if (event.instrument_id == 1) {
          saw_instrument_one = true;
          if (saw_instrument_two) ++route_errors;
        } else if (event.instrument_id == 2) {
          saw_instrument_two = true;
        } else {
          ++route_errors;
        }
        samples.push_back({event.local_sequence, static_cast<double>(
            event.consume_time_ns - event.dispatch_time_ns)});
      } else if (result.status == md::distribution::ConsumeStatus::Stale) {
        ++stale;
        skipped += result.skipped;
      } else if (finished.load(std::memory_order_acquire) &&
                 dispatcher.consumer_stats(0).pending == 0) {
        break;
      } else {
        cpu_relax();
      }
    }
  });
  std::thread producer([&] {
    pin_thread(options.cpu, "hot-update producer");
    const auto begin = Clock::now();
    const double interval_ns = 1e9 / static_cast<double>(target_rate);
    for (std::uint64_t sequence = 1; sequence <= messages; ++sequence) {
      const auto due = begin + std::chrono::nanoseconds(static_cast<std::uint64_t>(
          static_cast<double>(sequence - 1) * interval_ns));
      while (Clock::now() < due) cpu_relax();
      while (dispatcher.consumer_stats(0).pending >= 256) cpu_relax();
      auto event = make_event(sequence);
      event.instrument_id = sequence % 2 == 0 ? 2U : 1U;
      dispatcher.publish(event);
      published.store(sequence, std::memory_order_release);
    }
    finished.store(true, std::memory_order_release);
  });

  const std::uint64_t midpoint = messages / 2;
  while (published.load(std::memory_order_acquire) < midpoint) cpu_relax();
  const std::uint64_t update_sequence_before = published.load(std::memory_order_acquire);
  const auto update_begin = Clock::now();
  dispatcher.update_routes(instrument_routes(2));
  const auto update_end = Clock::now();
  const std::uint64_t update_sequence_after = published.load(std::memory_order_acquire);
  producer.join();
  consumer.join();

  const std::uint64_t window = std::min<std::uint64_t>(options.smoke ? 16 : 256,
                                                       messages / 4);
  const std::uint64_t near_begin = update_sequence_before > window
                                       ? update_sequence_before - window
                                       : 1;
  const std::uint64_t near_end = std::min(messages, update_sequence_after + window);
  std::vector<double> pre_samples;
  std::vector<double> near_samples;
  std::vector<double> post_samples;
  pre_samples.reserve(samples.size());
  near_samples.reserve(samples.size());
  post_samples.reserve(samples.size());
  for (const auto& sample : samples) {
    if (sample.sequence < near_begin) {
      pre_samples.push_back(sample.latency);
    } else if (sample.sequence > near_end) {
      post_samples.push_back(sample.latency);
    } else {
      near_samples.push_back(sample.latency);
    }
  }
  auto pre = sample_stats(pre_samples);
  auto near = sample_stats(near_samples);
  auto post = sample_stats(post_samples);
  const auto dispatcher_stats = dispatcher.stats();
  const auto consumer_stats = dispatcher.consumer_stats(0);
  const std::uint64_t lost = dispatcher_stats.matched - consumed;
  const auto update_ns = static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(update_end - update_begin).count());
  const bool latency_stable = pre.samples != 0 && near.samples != 0 && post.samples != 0 &&
                              near.p99 < pre.p99 * 1.20 && post.p99 < pre.p99 * 1.20;

  ScenarioResult output;
  output.passed = consumed == dispatcher_stats.matched && lost == 0 && skipped == 0 &&
                  stale == 0 && order_errors == 0 && route_errors == 0 &&
                  saw_instrument_one && saw_instrument_two &&
                  dispatcher_stats.published == messages &&
                  dispatcher_stats.matched == dispatcher_stats.enqueued &&
                  consumer_stats.dropped == 0 && update_sequence_before < messages &&
                  update_sequence_after <= messages && latency_stable;
  std::ostringstream text;
  text << std::setprecision(12) << "\"published\":" << dispatcher_stats.published
       << ",\"matched\":" << dispatcher_stats.matched << ",\"consumed\":" << consumed
       << ",\"lost\":" << lost << ",\"skipped\":" << skipped << ",\"stale\":" << stale
       << ",\"dropped\":" << consumer_stats.dropped
       << ",\"route_errors\":" << route_errors << ",\"order_errors\":" << order_errors
       << ",\"update_ns\":" << update_ns
       << ",\"update_sequence_before\":" << update_sequence_before
       << ",\"update_sequence_after\":" << update_sequence_after
       << ",\"in_flight\":" << (update_sequence_after - update_sequence_before)
       << ",\"near_window\":" << window << ",\"pre\":{";
  print_stats(text, pre);
  text << "},\"near\":{";
  print_stats(text, near);
  text << "},\"post\":{";
  print_stats(text, post);
  text << "}";
  output.values = text.str();
  return output;
}

ScenarioResult run_failover(const Options& options) {
  const std::uint64_t primary_messages = std::max<std::uint64_t>(
      8, scenario_messages(options, 128));
  auto primary_lifecycle = std::make_shared<AdapterLifecycle>();
  auto backup_lifecycle = std::make_shared<AdapterLifecycle>();
  md::ingest::SourceManagerConfig config;
  config.heartbeat_timeout_ms = 20;
  config.reconnect_backoff_ms = 1000;
  config.instruments = {1};
  md::ingest::SourceManager manager(
      std::make_unique<MockSourceAdapter>(primary_lifecycle),
      std::make_unique<MockSourceAdapter>(backup_lifecycle), config);
  const bool started = manager.start();
  const auto manager_begin = Clock::now();
  const auto elapsed_ms = [&]() {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - manager_begin)
            .count());
  };
  std::uint64_t accepted = 0;
  std::uint64_t primary_accepted = 0;
  std::uint64_t backup_accepted = 0;
  std::uint64_t duplicates_rejected = 0;
  std::uint64_t order_errors = 0;
  std::uint64_t poll_errors = 0;

  const auto send = [&](bool primary, std::uint64_t sequence, bool& accepted_result) {
    md::ingest::SourceEvent input;
    input.from_primary = primary;
    input.source_id = static_cast<std::uint16_t>(primary ? 1U : 2U);
    input.source_sequence = static_cast<std::int64_t>(sequence);
    input.event = make_event(sequence);
    input.event.source_id = input.source_id;
    accepted_result = manager.accept(input);
    if (accepted_result) {
      ++accepted;
      if (sequence != accepted) ++order_errors;
      if (primary) {
        ++primary_accepted;
      } else {
        ++backup_accepted;
      }
    }
  };

  if (started) {
    for (std::uint64_t sequence = 1; sequence <= primary_messages; ++sequence) {
      bool accepted_result = false;
      send(true, sequence, accepted_result);
    }
  }
  manager.on_heartbeat(true, elapsed_ms());
  const auto failure_begin = Clock::now();
  const auto failure_deadline = failure_begin + std::chrono::milliseconds(1000);
  while (started && manager.active_is_primary() && Clock::now() < failure_deadline) {
    if (!manager.poll(elapsed_ms())) ++poll_errors;
    if (manager.active_is_primary()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const double switch_ms = std::chrono::duration<double, std::milli>(
      Clock::now() - failure_begin).count();
  if (!manager.active_is_primary()) {
    bool duplicate_accepted = false;
    send(false, primary_messages, duplicate_accepted);
    if (!duplicate_accepted) ++duplicates_rejected;
    for (std::uint64_t sequence = primary_messages + 1;
         sequence <= primary_messages * 2; ++sequence) {
      bool accepted_result = false;
      send(false, sequence, accepted_result);
    }
  }
  bool old_primary_accepted = false;
  send(true, primary_messages + 1, old_primary_accepted);
  const std::uint64_t lost = primary_messages * 2 - accepted;
  manager.stop();

  ScenarioResult output;
  output.passed = started && manager.failed_over() && switch_ms < 100.0 &&
                  primary_accepted == primary_messages && backup_accepted == primary_messages &&
                  accepted == primary_messages * 2 && lost == 0 && duplicates_rejected == 1 &&
                  !old_primary_accepted && order_errors == 0 && poll_errors == 0 &&
                  primary_lifecycle->init == 1 && primary_lifecycle->start == 1 &&
                  primary_lifecycle->subscribe == 1 && primary_lifecycle->connect == 1 &&
                  primary_lifecycle->stop == 1 && backup_lifecycle->init == 1 &&
                  backup_lifecycle->start == 1 && backup_lifecycle->subscribe == 2 &&
                  backup_lifecycle->connect == 1 && backup_lifecycle->stop == 1;
  std::ostringstream text;
  text << std::setprecision(12) << "\"primary_published\":" << primary_messages
       << ",\"backup_published\":" << primary_messages
       << ",\"primary_accepted\":" << primary_accepted
       << ",\"backup_accepted\":" << backup_accepted << ",\"accepted\":" << accepted
       << ",\"lost\":" << lost << ",\"duplicates_rejected\":" << duplicates_rejected
       << ",\"old_primary_rejected\":" << (old_primary_accepted ? 0 : 1)
       << ",\"order_errors\":" << order_errors << ",\"poll_errors\":" << poll_errors
       << ",\"switch_ms\":" << switch_ms << ",\"watermark\":" << manager.watermark()
       << ",\"primary_init\":" << primary_lifecycle->init
       << ",\"primary_start\":" << primary_lifecycle->start
       << ",\"primary_subscribe\":" << primary_lifecycle->subscribe
       << ",\"primary_connect\":" << primary_lifecycle->connect
       << ",\"primary_stop\":" << primary_lifecycle->stop
       << ",\"backup_init\":" << backup_lifecycle->init
       << ",\"backup_start\":" << backup_lifecycle->start
       << ",\"backup_subscribe\":" << backup_lifecycle->subscribe
       << ",\"backup_connect\":" << backup_lifecycle->connect
       << ",\"backup_stop\":" << backup_lifecycle->stop;
  output.values = text.str();
  return output;
}

ScenarioResult run_anomaly_traffic(const Options& options) {
  const std::uint64_t groups = std::max<std::uint64_t>(
      1, (scenario_messages(options, 512) + 3) / 4);
  md::preprocess::Preprocessor processor;
  std::array<MarketEvent, 4> emitted{};
  std::int64_t preprocess_time_ns = 1000;
  std::uint64_t inputs = 0;
  std::uint64_t emitted_inputs = 0;
  std::uint64_t emitted_events = 0;
  std::uint64_t buffered = 0;
  std::uint64_t duplicates = 0;
  std::uint64_t rejected = 0;
  std::uint64_t status_errors = 0;
  std::uint64_t field_errors = 0;
  std::uint64_t hash_errors = 0;
  std::uint64_t order_errors = 0;
  std::uint64_t expected_sequence = 1;

  const auto process = [&](const MarketEvent& event, md::preprocess::ProcessStatus status,
                           std::size_t expected_emitted) {
    ++inputs;
    const auto result = processor.process(event, preprocess_time_ns++, emitted);
    if (result.status != status || result.emitted != expected_emitted) ++status_errors;
    if (result.status == md::preprocess::ProcessStatus::Emitted) ++emitted_inputs;
    if (result.status == md::preprocess::ProcessStatus::Buffered) ++buffered;
    if (result.status == md::preprocess::ProcessStatus::Duplicate) ++duplicates;
    if (result.status == md::preprocess::ProcessStatus::Rejected) ++rejected;
    for (std::size_t index = 0; index < result.emitted; ++index) {
      ++emitted_events;
      const auto expected = make_event(expected_sequence);
      const auto& actual = emitted[index];
      if (actual.source_sequence != static_cast<std::int64_t>(expected_sequence)) {
        ++order_errors;
      }
      const auto comparison = md::storage::compare_normalized(expected, actual);
      field_errors += static_cast<std::uint64_t>(comparison.differences.size());
      if (md::storage::normalized_hash(expected) != md::storage::normalized_hash(actual)) {
        ++hash_errors;
      }
      ++expected_sequence;
    }
  };

  for (std::uint64_t group = 0; group < groups; ++group) {
    const std::uint64_t base = group * 4 + 1;
    process(make_event(base), md::preprocess::ProcessStatus::Emitted, 1);
    process(make_event(base + 2), md::preprocess::ProcessStatus::Buffered, 0);
    process(make_event(base + 2), md::preprocess::ProcessStatus::Duplicate, 0);
    auto invalid = make_event(base + 1);
    invalid.price_scale = 0;
    process(invalid, md::preprocess::ProcessStatus::Rejected, 0);
    process(make_event(base + 1), md::preprocess::ProcessStatus::Emitted, 2);
    process(make_event(base + 3), md::preprocess::ProcessStatus::Emitted, 1);
  }

  md::preprocess::Preprocessor divergence_processor;
  auto first = make_event(1);
  auto second = first;
  second.source_id = 2;
  second.trade_price += 1;
  second.exchange_time_ns += 10;
  second.receive_time_ns = second.exchange_time_ns;
  const auto first_result = divergence_processor.process(first, 100, emitted);
  const auto second_result = divergence_processor.process(second, 200, emitted);
  const std::uint64_t divergence_events = static_cast<std::uint64_t>(
      first_result.divergences + second_result.divergences);

  md::control::ControlPlane control;
  md::control::ControlConfig control_config;
  control_config.generation = 1;
  control_config.alerts.disconnect_ns = 10;
  control_config.alerts.message_loss = 1;
  control_config.alerts.latency_p99_ns = 100;
  control_config.alerts.latency_p999_ns = 200;
  control_config.alerts.rss_bytes = 1024;
  control_config.alerts.context_switches = 1;
  control_config.alerts.divergence_ns = 1;
  control_config.alerts.overruns = 1;
  control_config.alerts.queue_highwater_percent = 80;
  const bool alert_configured = static_cast<bool>(control.publish(control_config));
  std::array<std::array<std::uint64_t, 2>, 6> alert_counts{};
  md::control::AlertOptions alert_options;
  alert_options.queue_capacity = 32;
  md::control::AlertManager alerts(control, alert_options,
      [&](const md::control::AlertEvent& event) {
        const auto kind = static_cast<std::size_t>(event.kind);
        ++alert_counts[kind][event.active ? std::size_t{1} : std::size_t{0}];
      });
  md::control::AlertObservation breached;
  breached.source_id = 1;
  breached.consumer_id = 1;
  breached.connected = false;
  breached.disconnected_ns = 10;
  breached.lost_messages = 1;
  breached.latency_p99_ns = 100;
  breached.latency_p999_ns = 200;
  breached.rss_bytes = 1024;
  breached.context_switches = 1;
  breached.divergence_ns = 5;
  breached.overruns = 1;
  breached.queue_highwater = 80;
  breached.queue_capacity = 100;
  alerts.evaluate(breached, 1000);
  md::control::AlertObservation recovered;
  recovered.source_id = 1;
  recovered.consumer_id = 1;
  alerts.evaluate(recovered, 2000);
  alerts.flush();
  std::uint64_t alert_errors = 0;
  for (const auto& counts : alert_counts) {
    if (counts[1] != 1 || counts[0] != 1) ++alert_errors;
  }

  ScenarioResult output;
  output.passed = inputs == groups * 6 && emitted_events == groups * 4 &&
                  emitted_inputs == groups * 3 && buffered == groups && duplicates == groups &&
                  rejected == groups && status_errors == 0 && field_errors == 0 &&
                  hash_errors == 0 && order_errors == 0 && divergence_events == 1 &&
                  second_result.divergence.divergent() && alert_configured &&
                  alert_errors == 0 && alerts.dropped_notifications() == 0;
  std::ostringstream text;
  text << std::setprecision(12) << "\"groups\":" << groups << ",\"inputs\":" << inputs
       << ",\"emitted_inputs\":" << emitted_inputs << ",\"emitted_events\":" << emitted_events
       << ",\"buffered\":" << buffered << ",\"duplicates\":" << duplicates
       << ",\"rejected\":" << rejected << ",\"status_errors\":" << status_errors
       << ",\"field_errors\":" << field_errors << ",\"hash_errors\":" << hash_errors
       << ",\"order_errors\":" << order_errors
       << ",\"divergence_events\":" << divergence_events
       << ",\"divergence_fields\":"
       << static_cast<std::uint32_t>(second_result.divergence.fields)
       << ",\"alert_kind_errors\":" << alert_errors
       << ",\"alert_dropped\":" << alerts.dropped_notifications()
       << ",\"alerts_recovered\":[";
  for (std::size_t kind = 0; kind < alert_counts.size(); ++kind) {
    if (kind != 0) text << ',';
    text << alert_counts[kind][0];
  }
  text << "],\"alerts_active\":[";
  for (std::size_t kind = 0; kind < alert_counts.size(); ++kind) {
    if (kind != 0) text << ',';
    text << alert_counts[kind][1];
  }
  text << ']';
  output.values = text.str();
  return output;
}

ScenarioResult run_replay_consistency(const Options& options) {
  const std::uint64_t messages = scenario_messages(options, 1000);
  const std::filesystem::path path =
      "/tmp/md_acceptance_replay_" + std::to_string(::getpid()) + ".journal";
  ScopedJournalFile cleanup(path);
  std::vector<MarketEvent> live;
  live.reserve(static_cast<std::size_t>(messages));
  std::uint64_t live_process_errors = 0;
  std::uint64_t append_retries = 0;
  std::uint64_t append_failures = 0;
  md::JournalStats journal_stats;
  {
    md::AsyncJournal journal(path, 4096);
    md::preprocess::Preprocessor live_processor;
    std::array<MarketEvent, 4> output{};
    for (std::uint64_t sequence = 1; sequence <= messages; ++sequence) {
      const auto input = make_event(sequence);
      const auto result = live_processor.process(
          input, 1000 + static_cast<std::int64_t>(sequence), output);
      if (result.status != md::preprocess::ProcessStatus::Emitted || result.emitted != 1) {
        ++live_process_errors;
      } else {
        live.push_back(output[0]);
      }
      if (!journal.append_sequenced(input)) {
        ++append_retries;
        journal.flush();
        if (!journal.append_sequenced(input)) ++append_failures;
      }
    }
    journal.close();
    journal_stats = journal.stats();
  }

  auto replay = md::AsyncJournal::replay(path);
  md::preprocess::Preprocessor replay_processor;
  std::array<MarketEvent, 4> output{};
  std::uint64_t replay_process_errors = 0;
  std::uint64_t field_errors = 0;
  std::uint64_t hash_errors = 0;
  std::uint64_t order_errors = 0;
  const std::size_t compared = std::min(live.size(), replay.events.size());
  for (std::size_t index = 0; index < replay.events.size(); ++index) {
    const auto input = replay.events[index];
    const auto result = replay_processor.process(
        input, 9000 + static_cast<std::int64_t>(index + 1), output);
    if (result.status != md::preprocess::ProcessStatus::Emitted || result.emitted != 1) {
      ++replay_process_errors;
      continue;
    }
    replay.events[index] = output[0];
    if (index < compared) {
      const auto comparison = md::storage::compare_normalized(live[index], output[0]);
      field_errors += static_cast<std::uint64_t>(comparison.differences.size());
      if (md::storage::normalized_hash(live[index]) !=
          md::storage::normalized_hash(output[0])) {
        ++hash_errors;
      }
      if (output[0].local_sequence != static_cast<std::uint64_t>(index + 1)) {
        ++order_errors;
      }
    }
  }
  const std::uint64_t live_hash =
      md::storage::normalized_hash(std::span<const MarketEvent>(live));
  const std::uint64_t replay_hash =
      md::storage::normalized_hash(std::span<const MarketEvent>(replay.events));
  const bool recovery_ok = replay.recovery.status == md::RecoveryStatus::Ok;

  ScenarioResult result;
  result.passed = messages != 0 && live.size() == messages && replay.events.size() == messages &&
                  live_process_errors == 0 && replay_process_errors == 0 &&
                  append_failures == 0 && field_errors == 0 && hash_errors == 0 &&
                  order_errors == 0 && live_hash == replay_hash && recovery_ok &&
                  journal_stats.accepted == messages && journal_stats.written == messages &&
                  journal_stats.dropped == append_retries && journal_stats.pending == 0 &&
                  journal_stats.closed && !journal_stats.failed;
  std::ostringstream text;
  text << std::setprecision(12) << "\"messages\":" << messages
       << ",\"live_events\":" << live.size() << ",\"replay_events\":" << replay.events.size()
       << ",\"compared_events\":" << compared
       << ",\"journal_accepted\":" << journal_stats.accepted
       << ",\"journal_written\":" << journal_stats.written
       << ",\"journal_dropped\":" << journal_stats.dropped
       << ",\"journal_batches\":" << journal_stats.batches
       << ",\"journal_pending\":" << journal_stats.pending
       << ",\"append_retries\":" << append_retries
       << ",\"append_failures\":" << append_failures
       << ",\"live_process_errors\":" << live_process_errors
       << ",\"replay_process_errors\":" << replay_process_errors
       << ",\"field_errors\":" << field_errors << ",\"hash_errors\":" << hash_errors
       << ",\"order_errors\":" << order_errors
       << ",\"recovery_records\":" << replay.recovery.records
       << ",\"recovery_status\":" << static_cast<unsigned int>(replay.recovery.status)
       << ",\"live_hash\":" << live_hash << ",\"replay_hash\":" << replay_hash;
  result.values = text.str();
  return result;
}

ScenarioResult run_field_consistency(const Options& options) {
  const std::uint64_t messages = scenario_messages(options, 1000);
  constexpr unsigned int consumer_count = 3;
  md::distribution::DispatcherOptions dispatcher_options;
  dispatcher_options.message_capacity = 4096;
  dispatcher_options.consumer_capacity = 16;
  md::distribution::LowLatencyDispatcher dispatcher(routes_for(consumer_count),
                                                    dispatcher_options);
  std::uint64_t deliveries = 0;
  std::uint64_t field_errors = 0;
  std::uint64_t hash_errors = 0;
  std::uint64_t order_errors = 0;
  std::uint64_t skipped = 0;
  std::uint64_t stale = 0;
  std::uint64_t timeouts = 0;
  for (std::uint64_t sequence = 1; sequence <= messages; ++sequence) {
    const auto original = make_field_event(sequence);
    dispatcher.publish(original);
    for (unsigned int consumer = 0; consumer < consumer_count; ++consumer) {
      MarketEvent received;
      const auto deadline = Clock::now() + std::chrono::seconds(1);
      auto result = dispatcher.consume(consumer, received);
      while (result.status == md::distribution::ConsumeStatus::Empty && Clock::now() < deadline) {
        result = dispatcher.consume(consumer, received);
      }
      skipped += result.skipped;
      if (result.status == md::distribution::ConsumeStatus::Stale) {
        ++stale;
        continue;
      }
      if (result.status != md::distribution::ConsumeStatus::Ready) {
        ++timeouts;
        continue;
      }
      ++deliveries;
      if (received.local_sequence != sequence) ++order_errors;
      const auto comparison = md::storage::compare_normalized(original, received);
      field_errors += static_cast<std::uint64_t>(comparison.differences.size());
      if (md::storage::normalized_hash(original) != md::storage::normalized_hash(received)) {
        ++hash_errors;
      }
    }
  }
  const auto dispatcher_stats = dispatcher.stats();
  const std::uint64_t expected_deliveries = messages * consumer_count;
  const std::uint64_t dropped = expected_deliveries - deliveries;

  ScenarioResult result;
  result.passed = dispatcher_stats.published == messages &&
                  dispatcher_stats.matched == expected_deliveries &&
                  dispatcher_stats.enqueued == expected_deliveries &&
                  deliveries == expected_deliveries && dropped == 0 && skipped == 0 &&
                  stale == 0 && timeouts == 0 && field_errors == 0 && hash_errors == 0 &&
                  order_errors == 0;
  std::ostringstream text;
  text << std::setprecision(12) << "\"messages\":" << messages
       << ",\"consumers\":" << consumer_count << ",\"checked_deliveries\":" << deliveries
       << ",\"expected_deliveries\":" << expected_deliveries
       << ",\"matched\":" << dispatcher_stats.matched
       << ",\"enqueued\":" << dispatcher_stats.enqueued << ",\"dropped\":" << dropped
       << ",\"skipped\":" << skipped << ",\"stale\":" << stale
       << ",\"timeouts\":" << timeouts << ",\"field_errors\":" << field_errors
       << ",\"hash_errors\":" << hash_errors << ",\"order_errors\":" << order_errors;
  result.values = text.str();
  return result;
}

ScenarioResult run_resource_short(const Options& options) {
  const std::uint64_t short_seconds = options.smoke ? 3 : 30;
  md::distribution::LowLatencyDispatcher dispatcher(routes_for(1));
  md::control::ProcSelfSampler sampler;
  md::control::ProcSample rss_before;
  md::control::ProcSample rss_after;
  md::control::ProcError proc_error;
  if (!sampler.sample(rss_before, proc_error)) {
    throw std::runtime_error("cannot sample process resources: " + proc_error.message);
  }
  std::atomic<bool> ready{false};
  std::atomic<bool> stop{false};
  bool sample_ok = false;
  ThreadResourceSample first;
  ThreadResourceSample last;
  Clock::time_point thread_begin;
  Clock::time_point thread_end;
  std::uint64_t published = 0;
  std::uint64_t consumed = 0;
  std::uint64_t stale = 0;
  std::thread core([&] {
    const long thread_id = ::syscall(SYS_gettid);
    sample_ok = read_thread_resource(thread_id, first);
    if (!sample_ok) {
      ready.store(true, std::memory_order_release);
      return;
    }
    thread_begin = Clock::now();
    ready.store(true, std::memory_order_release);
    std::uint64_t sequence = 0;
    while (!stop.load(std::memory_order_acquire)) {
      dispatcher.publish(make_event(++sequence));
      MarketEvent event;
      const auto result = dispatcher.consume(0, event);
      if (result.status == md::distribution::ConsumeStatus::Ready) {
        ++consumed;
      } else if (result.status == md::distribution::ConsumeStatus::Stale) {
        ++stale;
      }
    }
    published = sequence;
    thread_end = Clock::now();
    sample_ok = read_thread_resource(thread_id, last);
  });
  while (!ready.load(std::memory_order_acquire)) cpu_relax();
  if (sample_ok) {
    std::this_thread::sleep_for(std::chrono::seconds(
        static_cast<std::chrono::seconds::rep>(short_seconds)));
  }
  stop.store(true, std::memory_order_release);
  core.join();
  if (!sampler.sample(rss_after, proc_error)) {
    throw std::runtime_error("cannot sample process resources: " + proc_error.message);
  }
  const long ticks_per_second = ::sysconf(_SC_CLK_TCK);
  if (ticks_per_second <= 0) throw std::runtime_error("clock tick rate unavailable");
  const double elapsed_seconds = std::chrono::duration<double>(thread_end - thread_begin).count();
  const std::uint64_t cpu_ticks = sample_ok && last.cpu_ticks >= first.cpu_ticks
                                      ? last.cpu_ticks - first.cpu_ticks
                                      : 0;
  const std::uint64_t context_switches =
      sample_ok && last.context_switches >= first.context_switches
          ? last.context_switches - first.context_switches
          : 0;
  const double cpu_percent = sample_ok && elapsed_seconds > 0
                                 ? static_cast<double>(cpu_ticks) * 100.0 /
                                       static_cast<double>(ticks_per_second) / elapsed_seconds
                                 : 0.0;
  const double switches_per_second = sample_ok && elapsed_seconds > 0
                                         ? static_cast<double>(context_switches) / elapsed_seconds
                                         : 0.0;
  const std::int64_t rss_delta = rss_after.rss_bytes >= rss_before.rss_bytes
      ? static_cast<std::int64_t>(rss_after.rss_bytes - rss_before.rss_bytes)
      : -static_cast<std::int64_t>(rss_before.rss_bytes - rss_after.rss_bytes);
  const auto consumer_stats = dispatcher.consumer_stats(0);
  const std::uint64_t dropped = published - consumed;

  ScenarioResult result;
  result.passed = sample_ok && elapsed_seconds >= static_cast<double>(short_seconds) &&
                  published != 0 && consumed == published && dropped == 0 && stale == 0 &&
                  consumer_stats.dropped == 0 && cpu_percent >= 90.0 &&
                  switches_per_second < 10.0;
  std::ostringstream text;
  text << std::setprecision(12) << "\"short_window_seconds\":" << short_seconds
       << ",\"elapsed_seconds\":" << elapsed_seconds << ",\"published\":" << published
       << ",\"consumed\":" << consumed << ",\"dropped\":" << dropped
       << ",\"stale\":" << stale << ",\"queue_dropped\":" << consumer_stats.dropped
       << ",\"cpu_ticks_delta\":" << cpu_ticks << ",\"cpu_percent\":" << cpu_percent
       << ",\"context_switches_delta\":" << context_switches
       << ",\"context_switches_per_second\":" << switches_per_second
       << ",\"rss_before_bytes\":" << rss_before.rss_bytes
       << ",\"rss_after_bytes\":" << rss_after.rss_bytes
       << ",\"rss_delta_bytes\":" << rss_delta << ",\"long_run_memory_proven\":false";
  result.values = text.str();
  return result;
}

bool selected(const Options& options, const std::string& name) {
  return options.scenario == "all" || options.scenario == name;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    const auto options = parse_options(argc, argv);
    if (options.lock_memory) {
      const auto locked = md::distribution::lock_current_process_memory();
      if (!locked.applied) {
        std::cerr << "warning: mlockall failed: " << locked.error << '\n';
      }
    }
    // 生产者即主线程；消费者线程在各自入口显式绑核，避免继承这里的单核掩码。
    pin_thread(options.cpu, "producer");
    std::ofstream file;
    if (!options.output.empty()) {
      const auto parent = std::filesystem::path(options.output).parent_path();
      if (!parent.empty()) std::filesystem::create_directories(parent);
      file.open(options.output);
      if (!file) throw std::runtime_error("cannot open acceptance output");
    }
    std::ostream& out = options.output.empty() ? std::cout : file;
    out << std::setprecision(12) << "{\"schema\":\"md.acceptance.v1\",\"profile\":\""
        << (options.smoke ? "smoke" : "required-short") << "\",\"scenarios\":[";
    bool first = true;
    bool all_passed = true;
    // 统一记录场景结果：任一场景失败都会使 overall_status=failed，进程最终返回 1。
    const auto scenario = [&](const std::string& name, bool passed, auto values) {
      if (!first) out << ',';
      first = false;
      out << "{\"name\":\"" << name << "\",\"status\":\""
          << (passed ? "passed" : "failed") << "\"," << values << '}';
      all_passed = all_passed && passed;
    };

    // 绑核收益对比（诊断）：同一进程内交替跑"未绑核/绑核"两组，只隔离绑核这一个变量，
    // 因此强制关闭 --rt。输出各轮分位数与中位数比值，不参与 overall_status 判定。
    if (selected(options, "pin_compare") &&
        (options.scenario == "pin_compare" || options.cpu != kNoCpu)) {
      if (options.cpu == kNoCpu) {
        throw std::invalid_argument("--scenario pin_compare requires --cpu");
      }
      Options compare_options = options;
      compare_options.rt_priority = 0;
      std::vector<Stats> unpinned;
      std::vector<Stats> pinned;
      unpinned.reserve(options.rounds);
      pinned.reserve(options.rounds);
      const auto run_unpinned = [&] {
        restore_full_affinity();
        return measure_internal(compare_options);
      };
      const auto run_pinned = [&] {
        pin_thread(options.cpu, "producer");
        return measure_internal(compare_options);
      };
      for (unsigned int round = 0; round < options.rounds; ++round) {
        // 奇偶轮交换顺序，抵消"总有一组先跑"带来的预热偏差。
        if (round % 2 == 0) {
          unpinned.push_back(run_unpinned());
          pinned.push_back(run_pinned());
        } else {
          pinned.push_back(run_pinned());
          unpinned.push_back(run_unpinned());
        }
      }
      restore_full_affinity();
      const auto median = [](const std::vector<Stats>& source, double Stats::*field) {
        std::vector<double> values;
        values.reserve(source.size());
        for (const auto& item : source) values.push_back(item.*field);
        std::sort(values.begin(), values.end());
        return values.empty() ? 0.0 : values[values.size() / 2];
      };
      const auto ratio = [](double value, double base) {
        return base == 0.0 ? 0.0 : value / base;
      };
      scenario("pin_compare", true, [&]() -> std::string {
        std::ostringstream text;
        text << std::setprecision(12) << "\"cpu\":" << options.cpu
             << ",\"rounds\":" << options.rounds << ",\"unpinned\":[";
        for (std::size_t index = 0; index < unpinned.size(); ++index) {
          if (index != 0) text << ',';
          text << "{\"round\":" << (index + 1) << ',';
          print_stats(text, unpinned[index]);
          text << '}';
        }
        text << "],\"pinned\":[";
        for (std::size_t index = 0; index < pinned.size(); ++index) {
          if (index != 0) text << ',';
          text << "{\"round\":" << (index + 1) << ',';
          print_stats(text, pinned[index]);
          text << '}';
        }
        text << "],\"median_ratio\":{\"p50\":"
             << ratio(median(pinned, &Stats::p50), median(unpinned, &Stats::p50))
             << ",\"p99\":" << ratio(median(pinned, &Stats::p99), median(unpinned, &Stats::p99))
             << ",\"p999\":"
             << ratio(median(pinned, &Stats::p999), median(unpinned, &Stats::p999))
             << ",\"max\":" << ratio(median(pinned, &Stats::max), median(unpinned, &Stats::max))
             << '}';
        return text.str();
      }());
    }
    // 内部分发热路径延迟：测量单消费者 publish 耗时，逐轮检查 p50/p99/p999，单位均为 ns。
    // max 仅作为诊断信息输出，不参与判定：单样本最大值会被操作系统抢占、中断等
    // 外部停顿放大到数十微秒，不能反映代码本身的耗时。
    if (selected(options, "internal")) {
      for (unsigned int round = 0; round < options.rounds; ++round) {
        const auto stats = measure_internal(options);
        const bool passed = stats.p50 < 200 && stats.p99 < 500 && stats.p999 < 1000;
        scenario("internal_latency_round_" + std::to_string(round + 1), passed,
                 [&]() -> std::string {
          std::ostringstream text;
          text << std::setprecision(12) << "\"round\":" << (round + 1) << ',';
          print_stats(text, stats);
          return text.str();
        }());
      }
    }
    // 共享内存跨进程延迟：通过 fork 父子进程传递事件，重点要求 p999 < 500ns。
    if (selected(options, "shm")) {
      for (unsigned int round = 0; round < options.rounds; ++round) {
        const auto stats = measure_shm(options);
        const bool passed = stats.p50 < 500 && stats.p99 < 1000 && stats.p999 < 500;
        scenario("shm_latency_round_" + std::to_string(round + 1), passed,
                 [&]() -> std::string {
          std::ostringstream text;
          text << std::setprecision(12) << "\"round\":" << (round + 1) << ',';
          print_stats(text, stats);
          return text.str();
        }());
      }
    }
    // 分段延迟：完整链路 receive -> preprocess -> dispatch -> consume，
    // 输出接入、分发、投递和进程内端到端四段的分位数。
    if (selected(options, "latency_breakdown")) {
      const auto result = run_latency_breakdown(options);
      scenario("latency_breakdown", result.passed, result.values);
    }
    // 峰值吞吐：单消费者不限速发布，要求 >= 100 万条/s，且每轮零丢失、零乱序。
    if (selected(options, "throughput")) {
      for (unsigned int round = 0; round < options.rounds; ++round) {
        const auto result = run_distribution(options.messages, 1, 0, true, options.warmup,
                                             options.consumer_cpu);
        const bool passed = result.throughput >= 1000000 && result.dropped == 0 &&
                            result.order_errors == 0 && result.consumed == options.messages;
        scenario("peak_throughput_round_" + std::to_string(round + 1), passed,
                 [&]() -> std::string {
          std::ostringstream text;
          text << std::setprecision(12) << "\"round\":" << (round + 1)
               << ",\"published\":" << result.published << ",\"consumed\":" << result.consumed
               << ",\"dropped\":" << result.dropped << ",\"skipped\":" << result.skipped
               << ",\"stale\":" << result.stale << ",\"order_errors\":"
               << result.order_errors << ",\"throughput_per_s\":"
               << result.throughput << ",";
          print_stats(text, result.latency);
          return text.str();
        }());
      }
    }
    // 消费者扩展：测试 1/2/5/10/20 个消费者，要求全量投递、零丢失，p99 相对单消费者增幅 < 10%。
    if (selected(options, "scaling")) {
      double baseline_p99 = 0;
      for (const unsigned int consumers : {1U, 2U, 5U, 10U, 20U}) {
        const auto result = run_distribution(options.messages, consumers, 0, true,
                                             options.warmup, options.consumer_cpu);
        if (consumers == 1) baseline_p99 = result.latency.p99;
        const double increase = baseline_p99 == 0 ? 0.0 :
            (result.latency.p99 - baseline_p99) / baseline_p99;
        const bool passed = result.dropped == 0 && result.order_errors == 0 &&
                            result.consumed == options.messages * consumers && increase < 0.10;
        scenario("consumer_scaling_" + std::to_string(consumers), passed,
                 [&]() -> std::string {
          std::ostringstream text;
          text << std::setprecision(12) << "\"consumers\":" << consumers
               << ",\"published\":" << result.published
               << ",\"p99_increase_ratio\":" << increase << ",\"throughput_per_s\":"
               << result.throughput << ",\"dropped\":" << result.dropped
               << ",\"skipped\":" << result.skipped << ",\"stale\":" << result.stale
               << ",\"order_errors\":"
               << result.order_errors << ",\"consumed\":" << result.consumed << ",";
          print_stats(text, result.latency);
          return text.str();
        }());
      }
    }
    // 长时抖动：默认按 50 万条/s 运行 30 分钟，要求延迟标准差 < 1000ns，且零丢失、零乱序。
    if (selected(options, "jitter")) {
      const auto result = run_distribution(options.jitter_seconds * 500000, 1, 500000, false,
                                           10000, options.consumer_cpu);
      const bool passed = result.latency.stddev < 1000 && result.dropped == 0 &&
                          result.order_errors == 0 &&
                          result.consumed == options.jitter_seconds * 500000;
      scenario("jitter_30m", passed, [&]() -> std::string {
        std::ostringstream text;
        text << std::setprecision(12) << "\"duration_seconds\":" << options.jitter_seconds
             << ",\"published\":" << result.published << ",\"dropped\":" << result.dropped << ",\"skipped\":" << result.skipped
             << ",\"stale\":" << result.stale << ",\"order_errors\":"
             << result.order_errors << ",\"consumed\":"
             << result.consumed << ",";
        print_stats(text, result.latency);
        return text.str();
      }());
    }
    // 稳态吞吐：默认按 50 万条/s 运行 1 小时，要求达到目标速率且零丢失、零乱序；不能替代 24 小时验收。
    if (selected(options, "steady")) {
      const auto result = run_distribution(options.steady_seconds * 500000, 1, 500000, false,
                                           10000, options.consumer_cpu);
      const bool passed = result.throughput >= 500000 && result.dropped == 0 &&
                          result.order_errors == 0 &&
                          result.consumed == options.steady_seconds * 500000;
      scenario("steady_1h", passed, [&]() -> std::string {
        std::ostringstream text;
        text << std::setprecision(12) << "\"duration_seconds\":" << options.steady_seconds
             << ",\"published\":" << result.published << ",\"dropped\":" << result.dropped << ",\"skipped\":" << result.skipped
             << ",\"stale\":" << result.stale << ",\"order_errors\":"
             << result.order_errors << ",\"consumed\":"
             << result.consumed << ",\"throughput_per_s\":"
             << result.throughput << ",";
        print_stats(text, result.latency);
        return text.str();
      }());
    }
    // 3 倍行情风暴：对比 50 万与 150 万条/s，要求风暴期零丢失、零乱序，p99 相对基线增幅 < 20%。
    if (selected(options, "storm")) {
      const auto baseline = run_distribution(options.storm_seconds * 500000, 1, 500000, false,
                                             10000, options.consumer_cpu);
      const auto storm = run_distribution(options.storm_seconds * 1500000, 1, 1500000, false,
                                          10000, options.consumer_cpu);
      const bool passed = storm.dropped == 0 && storm.order_errors == 0 &&
                          storm.consumed == options.storm_seconds * 1500000 &&
                          storm.latency.p99 < baseline.latency.p99 * 1.20;
      scenario("storm_3x", passed, [&]() -> std::string {
        std::ostringstream text;
        text << std::setprecision(12) << "\"duration_seconds\":" << options.storm_seconds
             << ",\"published\":" << storm.published << ",\"baseline_p99_ns\":" << baseline.latency.p99
             << ",\"storm_p99_ns\":" << storm.latency.p99 << ",\"dropped\":"
             << storm.dropped << ",\"skipped\":" << storm.skipped << ",\"stale\":"
             << storm.stale << ",\"order_errors\":"
             << storm.order_errors << ",\"consumed\":" << storm.consumed
             << ",\"throughput_per_s\":" << storm.throughput;
        return text.str();
      }());
    }
    // 慢消费者隔离：慢队列应发生覆盖/丢帧，正常消费者仍须零丢失、零乱序，且 p99 相对基线增幅 < 10%。
    if (selected(options, "slow_consumer")) {
      const auto result = run_slow_consumer(options);
      scenario("slow_consumer", result.passed, result.values);
    }
    // 订阅热更新：运行中切换 instrument 路由，检查无丢失、错路由和乱序，并验证更新前后延迟稳定性。
    if (selected(options, "hot_update")) {
      const auto result = run_hot_update(options);
      scenario("hot_update", result.passed, result.values);
    }
    // 主备切换：模拟主源超时并切换备源，要求切换 < 100ms、零丢失、零乱序，并拒绝重复及旧主源事件。
    if (selected(options, "failover")) {
      const auto result = run_failover(options);
      scenario("failover", result.passed, result.values);
    }
    // 异常流量：覆盖重复、乱序缓冲、非法事件、多源分歧及告警恢复，检查输出字段、哈希和顺序。
    if (selected(options, "anomaly_traffic")) {
      const auto result = run_anomaly_traffic(options);
      scenario("anomaly_traffic", result.passed, result.values);
    }
    // 实时/回放一致性：实时事件经异步日志落盘后恢复，逐字段及哈希比较，要求日志最终写全且零差异。
    if (selected(options, "replay_consistency")) {
      const auto result = run_replay_consistency(options);
      scenario("replay_consistency", result.passed, result.values);
    }
    // 资源短测：忙轮询下采集 CPU、上下文切换和 RSS；要求零丢失、CPU >= 90%、切换 < 10 次/s，不证明 72 小时内存。
    if (selected(options, "resource_short")) {
      const auto result = run_resource_short(options);
      scenario("resource_short", result.passed, result.values);
    }
    // 全字段分发一致性：3 个消费者接收同一事件流，逐字段、哈希和顺序校验，要求零丢失、零超时。
    if (selected(options, "field_consistency")) {
      const auto result = run_field_consistency(options);
      scenario("field_consistency", result.passed, result.values);
    }
    out << "],\"overall_status\":\"" << (all_passed ? "passed" : "failed") << "\"}\n";
    return all_passed ? 0 : 1;
  } catch (const std::exception& error) {
    std::cerr << "md_acceptance: " << error.what() << '\n';
    return 2;
  }
}
