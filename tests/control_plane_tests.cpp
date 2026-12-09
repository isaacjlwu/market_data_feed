#include "market/control/alerts.h"
#include "market/control/control_plane.h"
#include "market/control/metrics.h"

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {

using md::MarketEvent;
using md::EventKind;
namespace control = md::control;

class TestFailure : public std::runtime_error {
 public:
  explicit TestFailure(const std::string& message) : std::runtime_error(message) {}
};

#define CHECK(condition)                                                          \
  do {                                                                            \
    if (!(condition)) {                                                           \
      throw TestFailure(std::string(__FILE__) + ":" + std::to_string(__LINE__) + \
                        ": CHECK failed: " #condition);                           \
    }                                                                             \
  } while (false)

control::ControlConfig dispatch_config() {
  control::ControlConfig config{};
  config.subscription_count = 1;
  config.subscriptions[0].strategy_id = 1;
  config.subscriptions[0].instrument_id = control::kAnyInstrument;
  config.subscriptions[0].event_mask = control::kAllEventKinds;
  config.subscriptions[0].enabled = true;

  config.route_count = 1;
  config.routes[0].strategy_id = 1;
  config.routes[0].source_id = control::kAnySource;
  config.routes[0].instrument_id = control::kAnyInstrument;
  config.routes[0].event_mask = control::kAllEventKinds;
  config.routes[0].enabled = true;

  config.acl_count = 1;
  config.acl[0].strategy_id = 1;
  config.acl[0].source_id = control::kAnySource;
  config.acl[0].instrument_id = control::kAnyInstrument;
  config.acl[0].event_mask = control::kAllEventKinds;
  config.acl[0].effect = control::AclEffect::Allow;
  config.acl[0].enabled = true;

  config.queue_count = 1;
  config.queues[0].consumer_id = 1;
  config.queues[0].capacity = 1024;
  config.queues[0].max_batch_size = 64;
  config.queues[0].overwrite_oldest = true;
  config.alerts.latency_p99_ns = 100;
  return config;
}

MarketEvent quote_event() {
  MarketEvent event{};
  event.kind = EventKind::Quote;
  event.source_id = 1;
  event.instrument_id = 42;
  return event;
}

void test_hot_update_and_reader_safety() {
  control::ControlPlane plane;
  CHECK(plane.publish(dispatch_config()));
  CHECK(plane.read()->generation == 1);
  const MarketEvent event = quote_event();
  CHECK(plane.should_dispatch(1, event, 10));

  std::atomic<bool> stop{false};
  std::atomic<bool> inconsistent{false};
  std::atomic<std::uint64_t> reads{0};
  std::thread reader([&] {
    while (!stop.load(std::memory_order_acquire)) {
      const auto config = plane.read();
      const std::uint64_t latency = config->alerts.latency_p99_ns;
      const std::uint32_t capacity = config->queues[0].capacity;
      if ((latency == 100 && capacity != 1024) ||
          (latency == 200 && capacity != 2048) ||
          (latency != 100 && latency != 200)) {
        inconsistent.store(true, std::memory_order_release);
      }
      reads.fetch_add(1, std::memory_order_relaxed);
    }
  });

  for (std::size_t iteration = 0; iteration < 600; ++iteration) {
    control::ControlConfig next = dispatch_config();
    next.alerts.latency_p99_ns = iteration % 2 == 0 ? 200 : 100;
    next.queues[0].capacity = iteration % 2 == 0 ? 2048 : 1024;
    CHECK(plane.publish(next));
    CHECK(!inconsistent.load(std::memory_order_acquire));
  }
  stop.store(true, std::memory_order_release);
  reader.join();
  CHECK(!inconsistent.load(std::memory_order_acquire));
  CHECK(reads.load(std::memory_order_relaxed) != 0);
  CHECK(plane.should_dispatch(1, event, 11));

  control::ControlConfig invalid = dispatch_config();
  invalid.queues[0].capacity = 1000;
  CHECK(plane.publish(invalid).status == control::PublishStatus::InvalidQueueCapacity);
}

void test_acl_negative_cases_and_audit() {
  control::ControlPlane plane;
  control::ControlConfig config{};
  config.acl_count = 2;
  config.acl[0].strategy_id = 7;
  config.acl[0].source_id = 3;
  config.acl[0].instrument_id = 42;
  config.acl[0].event_mask = control::event_kind_mask(EventKind::Quote);
  config.acl[0].effect = control::AclEffect::Allow;
  config.acl[1] = config.acl[0];
  config.acl[1].event_mask = control::event_kind_mask(EventKind::Trade);
  config.acl[1].effect = control::AclEffect::Deny;
  CHECK(plane.publish(config));

  CHECK(plane.authorize(7, 3, 42, EventKind::Quote).allowed);
  CHECK(!plane.authorize(8, 3, 42, EventKind::Quote).allowed);
  CHECK(!plane.authorize(7, 4, 42, EventKind::Quote).allowed);
  CHECK(!plane.authorize(7, 3, 43, EventKind::Quote).allowed);
  const auto denied = plane.authorize(7, 3, 42, EventKind::Trade);
  CHECK(!denied.allowed);
  CHECK(denied.reason == control::AuditReason::DeniedByRule);
  CHECK(plane.check_acl(7, 3, 42, EventKind::Quote).allowed);

  config.acl[0].enabled = false;
  CHECK(plane.publish(config));
  const auto dynamically_denied = plane.authorize(7, 3, 42, EventKind::Quote);
  CHECK(!dynamically_denied.allowed);
  CHECK(dynamically_denied.reason == control::AuditReason::DefaultDeny);

  std::size_t access_records = 0;
  std::size_t config_records = 0;
  control::AuditRecord record{};
  while (plane.try_take_audit(record)) {
    if (record.operation == control::AuditOperation::AclCheck) {
      ++access_records;
      CHECK(record.strategy_id == 7 || record.strategy_id == 8);
      CHECK(record.generation != 0);
    } else if (record.operation == control::AuditOperation::ConfigPublished) {
      ++config_records;
      CHECK(record.allowed);
    }
  }
  CHECK(access_records == 6);
  CHECK(config_records == 2);
}

void test_metrics_percentiles_counters_and_proc() {
  control::Metrics metrics;
  const auto baseline = metrics.snapshot_at(0);
  CHECK(baseline.latency.samples == 0);

  CHECK(metrics.record_received(2, 100));
  CHECK(metrics.record_dispatched(5, 80));
  CHECK(metrics.record_dropped(5, 3));
  CHECK(metrics.record_gap(2, 4));
  CHECK(metrics.record_overrun(5, 2));
  CHECK(metrics.record_queue_highwater(5, 64));
  CHECK(metrics.record_queue_highwater(5, 32));
  CHECK(metrics.set_consumer_state(5, control::ConsumerState::Paused));
  CHECK(metrics.record_source_failover(2));
  CHECK(!metrics.record_received(control::kMaxSources));
  for (std::int64_t latency = 1; latency <= 100; ++latency) {
    metrics.record_latency_ns(latency);
  }
  metrics.record_latency_ns(-1);

  const auto snapshot = metrics.snapshot_at(1000000000);
  CHECK(snapshot.counters.received == 100);
  CHECK(snapshot.counters.dispatched == 80);
  CHECK(snapshot.counters.dropped == 3);
  CHECK(snapshot.counters.gaps == 4);
  CHECK(snapshot.counters.overruns == 2);
  CHECK(snapshot.counters.source_failovers == 1);
  CHECK(snapshot.counters.queue_highwater == 64);
  CHECK(snapshot.sources[2].received == 100);
  CHECK(snapshot.sources[2].gaps == 4);
  CHECK(snapshot.sources[2].failovers == 1);
  CHECK(snapshot.consumers[5].dispatched == 80);
  CHECK(snapshot.consumers[5].dropped == 3);
  CHECK(snapshot.consumers[5].overruns == 2);
  CHECK(snapshot.consumers[5].queue_highwater == 64);
  CHECK(snapshot.consumers[5].state == control::ConsumerState::Paused);
  CHECK(snapshot.latency.samples == 100);
  CHECK(snapshot.latency.p50_ns == 50);
  CHECK(snapshot.latency.p99_ns == 99);
  CHECK(snapshot.latency.p999_ns == 100);
  CHECK(snapshot.latency.max_ns == 100);
  CHECK(snapshot.received_per_second == 100.0);
  CHECK(snapshot.dispatched_per_second == 80.0);

  // 分段延迟：接入 10ns、分发 20ns、投递 30ns、端到端 60ns。
  metrics.record_latency_breakdown(10, 20, 30, 60);
  metrics.record_latency_segment(control::LatencySegment::EndToEnd, 70);
  const auto segmented = metrics.snapshot_at(1000000000);
  const auto segment = [&](control::LatencySegment value) {
    return segmented.latency_segments[static_cast<std::size_t>(value)];
  };
  CHECK(segment(control::LatencySegment::Ingest).samples == 1);
  CHECK(segment(control::LatencySegment::Ingest).p50_ns == 10);
  CHECK(segment(control::LatencySegment::Dispatch).p50_ns == 20);
  CHECK(segment(control::LatencySegment::Delivery).samples == 101);
  CHECK(segment(control::LatencySegment::EndToEnd).samples == 2);
  CHECK(segment(control::LatencySegment::EndToEnd).p50_ns == 60);
  CHECK(segment(control::LatencySegment::EndToEnd).p99_ns == 70);
  CHECK(segment(control::LatencySegment::EndToEnd).max_ns == 70);
  // 负值时间戳缺失时忽略，不污染样本。
  metrics.record_latency_segment(control::LatencySegment::Ingest, -1);
  CHECK(metrics.snapshot_at(1000000000)
            .latency_segments[static_cast<std::size_t>(control::LatencySegment::Ingest)]
            .samples == 1);

  control::ProcSelfSampler sampler;
  control::ProcSample proc{};
  control::ProcError error{};
  CHECK(sampler.sample(proc, error));
  CHECK(error.code == control::ProcErrorCode::None);
  CHECK(proc.rss_bytes != 0);

  control::ProcSelfSampler missing("/definitely/missing/self/stat",
                                   "/definitely/missing/self/status");
  CHECK(!missing.sample(proc, error));
  CHECK(error.code == control::ProcErrorCode::OpenFailed);
  CHECK(error.system_errno != 0);
  CHECK(!error.message.empty());
}

control::AlertThresholds alert_thresholds() {
  control::AlertThresholds thresholds{};
  thresholds.disconnect_ns = 10;
  thresholds.message_loss = 1;
  thresholds.latency_p99_ns = 50;
  thresholds.rss_bytes = 1000;
  thresholds.context_switches = 100;
  thresholds.divergence_ns = 5;
  thresholds.overruns = 1;
  thresholds.queue_highwater_percent = 80;
  return thresholds;
}

void test_every_alert_pause_and_recovery() {
  control::ControlPlane plane;
  control::ControlConfig config{};
  config.alerts = alert_thresholds();
  CHECK(plane.publish(config));

  control::AlertOptions options{};
  options.pause_source_on_disconnect = true;
  options.pause_source_on_loss = true;
  options.pause_source_on_divergence = true;
  options.pause_consumer_on_latency = true;
  options.pause_consumer_on_resource = true;
  options.pause_consumer_on_overrun = true;
  std::vector<control::AlertEvent> events;
  control::AlertManager manager(
      plane, options, [&](const control::AlertEvent& event) { events.push_back(event); });

  control::AlertObservation observation{};
  observation.source_id = 1;
  observation.connected = false;
  observation.disconnected_ns = 11;
  manager.evaluate(observation, 101);
  manager.evaluate(observation, 102);  // Active alerts do not repeat.

  observation = control::AlertObservation{};
  observation.source_id = 2;
  observation.lost_messages = 1;
  manager.evaluate(observation, 103);

  observation = control::AlertObservation{};
  observation.source_id = 3;
  observation.divergence_ns = -6;
  manager.evaluate(observation, 104);

  observation = control::AlertObservation{};
  observation.consumer_id = 4;
  observation.latency_p99_ns = 60;
  manager.evaluate(observation, 105);

  observation = control::AlertObservation{};
  observation.consumer_id = 5;
  observation.rss_bytes = 1000;
  manager.evaluate(observation, 106);

  observation = control::AlertObservation{};
  observation.consumer_id = 6;
  observation.overruns = 1;
  manager.evaluate(observation, 107);
  manager.flush();

  CHECK(events.size() == 6);
  std::array<bool, 6> seen{};
  for (const auto& event : events) {
    CHECK(event.active);
    CHECK(event.timestamp_ns != 0);
    seen[static_cast<std::size_t>(event.kind)] = true;
  }
  for (const bool value : seen) {
    CHECK(value);
  }
  CHECK(plane.source_paused(1));
  CHECK(plane.source_paused(2));
  CHECK(plane.source_paused(3));
  CHECK(plane.consumer_paused(4));
  CHECK(plane.consumer_paused(5));
  CHECK(plane.consumer_paused(6));

  observation = control::AlertObservation{};
  observation.source_id = 1;
  manager.evaluate(observation, 201);
  observation.source_id = 2;
  manager.evaluate(observation, 202);
  observation.source_id = 3;
  manager.evaluate(observation, 203);

  observation = control::AlertObservation{};
  observation.consumer_id = 4;
  manager.evaluate(observation, 204);
  observation.consumer_id = 5;
  manager.evaluate(observation, 205);
  observation.consumer_id = 6;
  manager.evaluate(observation, 206);
  manager.flush();

  CHECK(events.size() == 12);
  for (std::size_t index = 6; index < events.size(); ++index) {
    CHECK(!events[index].active);
  }
  CHECK(!plane.source_paused(1));
  CHECK(!plane.source_paused(2));
  CHECK(!plane.source_paused(3));
  CHECK(!plane.consumer_paused(4));
  CHECK(!plane.consumer_paused(5));
  CHECK(!plane.consumer_paused(6));

  CHECK(manager.pause_source(9));
  CHECK(plane.source_paused(9));
  CHECK(manager.resume_source(9));
  CHECK(!plane.source_paused(9));
  CHECK(manager.pause_consumer(9));
  CHECK(manager.resume_consumer(9));
  CHECK(!manager.pause_source(300));
}

void test_alert_queue_is_bounded() {
  control::ControlPlane plane;
  control::ControlConfig config{};
  config.alerts.message_loss = 1;
  CHECK(plane.publish(config));

  control::AlertOptions options{};
  options.queue_capacity = 1;
  std::mutex gate_mutex;
  std::condition_variable gate_cv;
  bool first_entered = false;
  bool release_first = false;
  control::AlertManager manager(
      plane, options, [&](const control::AlertEvent&) {
        std::unique_lock<std::mutex> lock(gate_mutex);
        if (!first_entered) {
          first_entered = true;
          gate_cv.notify_all();
          gate_cv.wait(lock, [&] { return release_first; });
        }
      });

  control::AlertObservation observation{};
  observation.lost_messages = 1;
  observation.source_id = 0;
  manager.evaluate(observation);
  {
    std::unique_lock<std::mutex> lock(gate_mutex);
    gate_cv.wait(lock, [&] { return first_entered; });
  }
  for (control::SourceId source = 1; source <= 20; ++source) {
    observation.source_id = source;
    manager.evaluate(observation);
  }
  CHECK(manager.dropped_notifications() != 0);
  {
    std::lock_guard<std::mutex> lock(gate_mutex);
    release_first = true;
  }
  gate_cv.notify_all();
  manager.flush();
  CHECK(manager.pending() == 0);
}

}  // namespace

int main() {
  try {
    test_hot_update_and_reader_safety();
    test_acl_negative_cases_and_audit();
    test_metrics_percentiles_counters_and_proc();
    test_every_alert_pause_and_recovery();
    test_alert_queue_is_bounded();
    std::cout << "control plane tests passed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
