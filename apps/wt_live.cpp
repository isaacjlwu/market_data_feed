#include "wt_live.h"

#include "market/spsc_queue.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace md {
namespace {

std::int64_t current_time_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

class NormalizedJournal {
 public:
  NormalizedJournal(const std::string& path, std::size_t queue_capacity)
      : queue_capacity_(queue_capacity), queue_(queue_capacity) {
    try {
      journal_ = std::make_unique<AsyncJournal>(path, queue_capacity);
    } catch (const std::system_error& error) {
      initialization_error_ = error.code().value();
      failed_.store(true, std::memory_order_release);
    } catch (const std::exception&) {
      failed_.store(true, std::memory_order_release);
    }
  }

  ~NormalizedJournal() { stop(); }

  void start() {
    if (journal_ != nullptr && !stopping_.load(std::memory_order_acquire) &&
        !worker_.joinable()) {
      worker_ = std::thread([this] { run(); });
    }
  }

  void publish(const MarketEvent& event) noexcept {
    if (journal_ == nullptr || failed_.load(std::memory_order_acquire)) {
      dropped_.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    if (!queue_.try_push(event)) {
      dropped_.fetch_add(1, std::memory_order_relaxed);
      failed_.store(true, std::memory_order_release);
    }
  }

  JournalStats stats() const {
    JournalStats result = journal_ == nullptr ? JournalStats{} : journal_->stats();
    result.dropped = dropped_.load(std::memory_order_acquire);
    result.queue_capacity = queue_capacity_;
    result.failed = result.failed || failed_.load(std::memory_order_acquire);
    if (journal_ == nullptr) {
      result.closed = closed_.load(std::memory_order_acquire);
      result.error_code = initialization_error_;
    }
    return result;
  }

  void stop() {
    bool expected = false;
    if (!stopping_.compare_exchange_strong(expected, true)) return;
    stopping_.store(true, std::memory_order_release);
    if (worker_.joinable()) worker_.join();
    if (journal_ != nullptr) journal_->close();
    closed_.store(true, std::memory_order_release);
  }

 private:
  void run() {
    MarketEvent event;
    while (!stopping_.load(std::memory_order_acquire) || !queue_.empty()) {
      if (!queue_.try_pop(event)) {
        std::this_thread::yield();
        continue;
      }
      if (failed_.load(std::memory_order_acquire) ||
          !journal_->append_sequenced(event).has_value()) {
        dropped_.fetch_add(1, std::memory_order_relaxed);
        failed_.store(true, std::memory_order_release);
      }
    }
  }

  std::size_t queue_capacity_;
  SpscQueue<MarketEvent> queue_;
  std::unique_ptr<AsyncJournal> journal_;
  std::thread worker_;
  std::atomic<bool> stopping_{false};
  std::atomic<bool> failed_{false};
  std::atomic<bool> closed_{false};
  std::atomic<std::uint64_t> dropped_{0};
  int initialization_error_{0};
};

distribution::RouteDefinition make_routes(const WtRuntimeOptions& options) {
  if (options.live.instruments.size() > std::numeric_limits<std::uint32_t>::max()) {
    throw std::invalid_argument("too many WT live instruments");
  }
  distribution::RouteDefinition routes;
  routes.limits.max_instrument_id =
      static_cast<std::uint32_t>(options.live.instruments.size());
  routes.subscriptions.resize(1);
  return routes;
}

}  // namespace

class WtLiveRuntime::Impl {
 public:
  Impl(WtRuntimeOptions value, EventSink sink, AlertSink alert_sink)
      : options(std::move(value)),
        event_sink(std::move(sink)),
        adapter(options.live, [this](const MarketEvent& event) { process_event(event); }),
        preprocessor(options.preprocess),
        dispatcher(make_routes(options), options.dispatcher),
        hot_cache(options.hot_cache),
        alerts(control, options.alerts, std::move(alert_sink)),
        ready(options.preprocess.reorder_window) {
    if (!options.normalized_journal_path.empty()) {
      normalized_journal = std::make_unique<NormalizedJournal>(
          options.normalized_journal_path, options.normalized_journal_queue_capacity);
    }
    if (!options.normalized_mmap_directory.empty()) {
      SegmentJournalOptions segment;
      segment.directory = options.normalized_mmap_directory;
      segment.segment_bytes = options.normalized_segment_bytes;
      segment.preload = options.normalized_mmap_preload;
      normalized_mmap = std::make_unique<SegmentJournalWriter>(
          segment, SegmentStreamKind::Normalized, 0, 0);
    }
    configure_control();
    metrics.set_consumer_state(0, control::ConsumerState::Starting);
  }

  ~Impl() { stop(); }

  bool init(wtp::WTSVariant& config) { return adapter.init(config); }

  bool start() {
    if (stopped.load() || !adapter.start()) return false;
    if (normalized_journal != nullptr) normalized_journal->start();
    if (monitor_worker.joinable()) return true;
    metrics.set_consumer_state(0, control::ConsumerState::Running);
    monitoring.store(true, std::memory_order_release);
    monitor_worker = std::thread([this] { run_monitor(); });
    return true;
  }

  bool connect() {
    if (stopped.load()) return false;
    connection_attempted.store(true, std::memory_order_release);
    session_disconnected.store(false, std::memory_order_release);
    disconnected_since_ns.store(0, std::memory_order_release);
    const bool result = adapter.connect();
    if (!result) mark_disconnected();
    return result;
  }

  bool subscribe(const wtp::CodeSet& codes) { return adapter.subscribe(codes); }

  void stop() {
    bool expected = false;
    if (!stopped.compare_exchange_strong(expected, true)) return;
    adapter.stop();
    if (normalized_journal != nullptr) normalized_journal->stop();
    if (normalized_mmap != nullptr) normalized_mmap->close();
    monitoring.store(false, std::memory_order_release);
    if (monitor_worker.joinable()) monitor_worker.join();
    metrics.set_consumer_state(0, control::ConsumerState::Stopped);
    evaluate_alerts();
    alerts.flush();
  }

  bool connected() const noexcept { return adapter.connected(); }

  wtp::IParserApi* native_parser() noexcept { return adapter.native_parser(); }

  WtRuntimeStats stats() const {
    const auto live = adapter.stats();
    return {delivered.load(),
            live.rejected,
            live.backpressure_failures,
            live.pending + dispatcher.consumer_stats(0).pending,
            live.front_connections,
            live.login_events,
            live.disconnections,
            live.raw_dropped,
            live.raw_mmap_dropped,
            preprocessed.load(),
            preprocess_rejected.load(),
            preprocess_dropped.load(),
            dispatched.load(),
            control_dropped.load(),
            cached.load(),
            cache_rejected.load(),
            consumer_dropped.load(),
            consumer_overruns.load(),
            alerts.dropped_notifications(),
            mmap_dropped.load(std::memory_order_acquire),
            normalized_journal == nullptr ? JournalStats{} : normalized_journal->stats()};
  }

 private:
  void configure_control() {
    control::ControlConfig config = options.control;
    if (config.subscription_count == 0 && config.route_count == 0 && config.acl_count == 0) {
      config.default_acl_allow = true;
      config.subscription_count = 1;
      config.subscriptions[0].strategy_id = 0;
      config.route_count = 1;
      config.routes[0].strategy_id = 0;
    }
    if (!control.publish(config)) {
      throw std::invalid_argument("invalid WT live control configuration");
    }
  }

  void mark_disconnected() {
    session_disconnected.store(true, std::memory_order_release);
    std::int64_t expected = 0;
    disconnected_since_ns.compare_exchange_strong(expected, current_time_ns(),
                                                  std::memory_order_release);
  }

  void observe_adapter() {
    const auto live = adapter.stats();
    if (live.login_events != observed_logins) {
      observed_logins = live.login_events;
      session_disconnected.store(false, std::memory_order_release);
      disconnected_since_ns.store(0, std::memory_order_release);
    }
    if (live.disconnections != observed_disconnections) {
      observed_disconnections = live.disconnections;
      mark_disconnected();
    }
    if (live.front_connections > observed_fronts) {
      if (observed_fronts != 0) {
        metrics.record_source_failover(options.live.source_id,
                                       live.front_connections - observed_fronts);
      }
      observed_fronts = live.front_connections;
    }
    if (live.backpressure_failures > observed_backpressure) {
      const auto dropped = live.backpressure_failures - observed_backpressure;
      observed_backpressure = live.backpressure_failures;
      metrics.record_dropped(0, dropped);
    }
  }

  void process_event(const MarketEvent& event) {
    metrics.record_received(event.source_id);
    const auto result = preprocessor.process(event, current_time_ns(), ready);
    if (result.sequence.gap.present) {
      const auto& gap = result.sequence.gap;
      const auto missing =
          static_cast<std::uint64_t>(gap.last_sequence - gap.first_sequence) + 1;
      metrics.record_gap(event.source_id, missing);
    }
    if (result.status == preprocess::ProcessStatus::Rejected) {
      ++preprocess_rejected;
      metrics.record_dropped(0);
    } else if (result.status == preprocess::ProcessStatus::Duplicate ||
               result.status == preprocess::ProcessStatus::CapacityExceeded ||
               result.status == preprocess::ProcessStatus::OutputFull) {
      ++preprocess_dropped;
      metrics.record_dropped(0);
    }

    preprocessed.fetch_add(static_cast<std::uint64_t>(result.emitted));
    for (std::size_t index = 0; index < result.emitted; ++index) {
      MarketEvent processed = ready[index];
      processed.local_sequence = ++next_local_sequence;
      if (normalized_journal != nullptr) normalized_journal->publish(processed);
      if (normalized_mmap != nullptr && !normalized_mmap->append_normalized(processed)) {
        mmap_dropped.fetch_add(1, std::memory_order_relaxed);
      }
      if (hot_cache.publish(processed)) {
        ++cached;
      } else {
        ++cache_rejected;
      }

      if (!control.should_dispatch(0, processed,
                                   static_cast<std::uint64_t>(current_time_ns()))) {
        ++control_dropped;
        metrics.record_dropped(0);
        continue;
      }
      const auto published = dispatcher.publish(processed);
      ++dispatched;
      if (published.overwritten != 0) {
        consumer_overruns.fetch_add(published.overwritten);
        metrics.record_overrun(0, published.overwritten);
      }
      const auto pending = dispatcher.consumer_stats(0).pending;
      const auto highwater = static_cast<std::uint32_t>(
          std::min<std::size_t>(pending, std::numeric_limits<std::uint32_t>::max()));
      metrics.record_queue_highwater(0, highwater);
      drain_consumer();
    }
  }

  void drain_consumer() {
    for (;;) {
      MarketEvent event;
      const auto result = dispatcher.consume(0, event);
      if (result.skipped != 0) {
        consumer_dropped.fetch_add(result.skipped);
        metrics.record_dropped(0, result.skipped);
      }
      if (result.status == distribution::ConsumeStatus::Empty) return;
      if (result.status == distribution::ConsumeStatus::Stale) {
        ++consumer_dropped;
        metrics.record_dropped(0);
        continue;
      }
      metrics.record_dispatched(0);
      metrics.record_latency_ns(event.consume_time_ns - event.receive_time_ns);
      if (event_sink) event_sink(event);
      ++delivered;
    }
  }

  void evaluate_alerts() {
    observe_adapter();
    const auto snapshot = metrics.snapshot();
    control::AlertObservation observation;
    observation.source_id = options.live.source_id;
    observation.consumer_id = 0;
    const bool attempted = connection_attempted.load(std::memory_order_acquire);
    observation.connected =
        !attempted || (adapter.connected() && !session_disconnected.load(std::memory_order_acquire));
    const auto since = disconnected_since_ns.load(std::memory_order_acquire);
    if (attempted && !observation.connected && since > 0) {
      observation.disconnected_ns =
          static_cast<std::uint64_t>(std::max<std::int64_t>(0, current_time_ns() - since));
    }
    observation.lost_messages = snapshot.counters.gaps + snapshot.counters.dropped;
    observation.latency_p99_ns = static_cast<std::uint64_t>(snapshot.latency.p99_ns);
    observation.latency_p999_ns = static_cast<std::uint64_t>(snapshot.latency.p999_ns);
    observation.overruns = snapshot.counters.overruns;
    observation.queue_highwater = snapshot.consumers[0].queue_highwater;
    observation.queue_capacity = static_cast<std::uint32_t>(std::min<std::size_t>(
        options.dispatcher.consumer_capacity, std::numeric_limits<std::uint32_t>::max()));
    alerts.evaluate(observation, static_cast<std::uint64_t>(current_time_ns()));
  }

  void run_monitor() {
    while (monitoring.load(std::memory_order_acquire)) {
      evaluate_alerts();
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }

  WtRuntimeOptions options;
  EventSink event_sink;
  WtLiveAdapter adapter;
  preprocess::Preprocessor preprocessor;
  distribution::LowLatencyDispatcher dispatcher;
  storage::HotCache hot_cache;
  control::ControlPlane control;
  control::Metrics metrics;
  control::AlertManager alerts;
  std::vector<MarketEvent> ready;
  std::unique_ptr<NormalizedJournal> normalized_journal;
  std::unique_ptr<SegmentJournalWriter> normalized_mmap;
  std::atomic<std::uint64_t> mmap_dropped{0};

  std::atomic<bool> stopped{false};
  std::atomic<bool> monitoring{false};
  std::atomic<bool> connection_attempted{false};
  std::atomic<bool> session_disconnected{false};
  std::atomic<std::int64_t> disconnected_since_ns{0};
  std::atomic<std::uint64_t> delivered{0};
  std::atomic<std::uint64_t> preprocessed{0};
  std::atomic<std::uint64_t> preprocess_rejected{0};
  std::atomic<std::uint64_t> preprocess_dropped{0};
  std::atomic<std::uint64_t> dispatched{0};
  std::atomic<std::uint64_t> control_dropped{0};
  std::atomic<std::uint64_t> cached{0};
  std::atomic<std::uint64_t> cache_rejected{0};
  std::atomic<std::uint64_t> consumer_dropped{0};
  std::atomic<std::uint64_t> consumer_overruns{0};
  std::uint64_t next_local_sequence{0};
  std::uint64_t observed_logins{0};
  std::uint64_t observed_disconnections{0};
  std::uint64_t observed_fronts{0};
  std::uint64_t observed_backpressure{0};
  std::thread monitor_worker;
};

WtLiveRuntime::WtLiveRuntime(WtRuntimeOptions options, EventSink event_sink,
                             AlertSink alert_sink)
    : impl_(std::make_unique<Impl>(std::move(options), std::move(event_sink),
                                  std::move(alert_sink))) {}
WtLiveRuntime::~WtLiveRuntime() = default;
bool WtLiveRuntime::init(wtp::WTSVariant& parser_config) { return impl_->init(parser_config); }
bool WtLiveRuntime::start() { return impl_->start(); }
bool WtLiveRuntime::connect() { return impl_->connect(); }
bool WtLiveRuntime::subscribe(const wtp::CodeSet& full_codes) {
  return impl_->subscribe(full_codes);
}
void WtLiveRuntime::stop() { impl_->stop(); }
bool WtLiveRuntime::connected() const noexcept { return impl_->connected(); }
WtRuntimeStats WtLiveRuntime::stats() const { return impl_->stats(); }
wtp::IParserApi* WtLiveRuntime::native_parser() noexcept { return impl_->native_parser(); }

}  // namespace md
