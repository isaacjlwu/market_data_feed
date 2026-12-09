#include "market/ingest/adapter.h"
#include "market/ingest/callback_queue.h"
#include "market/ingest/raw_recorder.h"
#include "market/ingest/source_manager.h"

#include <array>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include <unistd.h>

namespace {

#define CHECK(expression) do { if (!(expression)) throw std::runtime_error(#expression); } while (false)

class MockAdapter final : public md::ingest::ISourceAdapter {
 public:
  explicit MockAdapter(md::Protocol protocol) : protocol_(protocol) {}
  md::Protocol protocol() const noexcept override { return protocol_; }
  bool init(const md::ingest::AdapterConfig& config) override {
    initialized_ = true;
    instruments_ = config.instruments;
    return true;
  }
  bool start() override { state_ = md::SessionState::Connecting; return true; }
  bool subscribe(const std::vector<std::uint32_t>& instruments) override {
    instruments_ = instruments;
    return !instruments.empty();
  }
  bool connect() override { state_ = md::SessionState::Streaming; return true; }
  void stop() noexcept override { state_ = md::SessionState::Closed; }
  md::SessionState state() const noexcept override { return state_; }
  std::string last_error() const override { return error_; }

 private:
  md::Protocol protocol_;
  md::SessionState state_{md::SessionState::Disconnected};
  bool initialized_{false};
  std::vector<std::uint32_t> instruments_;
  std::string error_;
};

std::unique_ptr<md::ingest::ISourceAdapter> mock(md::Protocol protocol) {
  return std::make_unique<MockAdapter>(protocol);
}

void test_registry() {
  md::ingest::AdapterRegistry registry;
  CHECK(registry.descriptors().size() == 12);
  CHECK(registry.find(md::Protocol::CmeMdp) != nullptr);
  CHECK(registry.find(md::Protocol::Http) != nullptr);
  CHECK(registry.create(md::Protocol::CmeMdp) == nullptr);
  registry.register_factory(md::Protocol::Custom, [] { return mock(md::Protocol::Custom); });
  auto adapter = registry.create(md::Protocol::Custom);
  CHECK(adapter != nullptr && adapter->protocol() == md::Protocol::Custom);
}

void test_failover_and_deduplication() {
  md::ingest::SourceManagerConfig config;
  config.heartbeat_timeout_ms = 5;
  config.reconnect_backoff_ms = 2;
  config.instruments = {42};
  md::ingest::SourceManager manager(mock(md::Protocol::Custom), mock(md::Protocol::Itch), config);
  CHECK(manager.start());
  manager.on_heartbeat(true, 10);
  md::ingest::SourceEvent event;
  event.from_primary = true;
  event.source_sequence = 7;
  CHECK(manager.accept(event));
  CHECK(!manager.accept(event));
  event.event.channel_id = 1;
  CHECK(manager.accept(event));
  event.event.channel_id = 0;
  CHECK(manager.poll(15));
  CHECK(manager.poll(16));
  CHECK(!manager.active_is_primary() && manager.failed_over());
  CHECK(manager.watermark() == 7);
  event.from_primary = false;
  CHECK(!manager.accept(event));
  event.source_sequence = 8;
  CHECK(manager.accept(event));
  CHECK(manager.manual_failover());
  CHECK(manager.active_is_primary());
  manager.stop();
}

void test_raw_recorder() {
  const auto path = std::filesystem::temp_directory_path() /
                    ("project1-raw-" + std::to_string(::getpid()) + ".bin");
  std::filesystem::remove(path);
  {
    md::ingest::RawRecorder recorder(path.string(), 4, 128);
    const std::array<std::uint8_t, 4> wire{1, 2, 3, 4};
    md::ingest::RawRecordView view;
    view.data = wire.data();
    view.size = wire.size();
    view.source_sequence = 9;
    view.receive_time_ns = 100;
    CHECK(recorder.try_record(view));
    view.capture_kind = md::ingest::CaptureKind::NativeCallback;
    view.protocol = md::Protocol::Ctp;
    CHECK(recorder.try_record(view));
    CHECK(recorder.flush());
    CHECK(recorder.recorded() == 2);
    recorder.close();
  }
  std::vector<md::ingest::RawRecord> records;
  std::string error;
  CHECK(md::ingest::RawRecorder::read(path.string(), records, error));
  CHECK(records.size() == 2);
  CHECK(records[0].capture_kind == md::ingest::CaptureKind::WireBytes);
  CHECK(records[1].capture_kind == md::ingest::CaptureKind::NativeCallback);
  CHECK(records[1].protocol == md::Protocol::Ctp);
  CHECK(records[0].bytes == std::vector<std::uint8_t>({1, 2, 3, 4}));
  std::filesystem::resize_file(path, std::filesystem::file_size(path) - 1);
  records.clear();
  CHECK(!md::ingest::RawRecorder::read(path.string(), records, error));
  CHECK(error == "truncated raw payload");
  std::filesystem::remove(path);
}

void test_callback_queue() {
  md::ingest::CallbackQueue queue(2);
  md::MarketEvent event;
  CHECK(queue.try_submit(event));
  CHECK(queue.try_submit(event));
  CHECK(!queue.try_submit(event));
  CHECK(queue.dropped() == 1);
  md::MarketEvent output;
  CHECK(queue.try_consume(output));
  CHECK(queue.try_consume(output));
  CHECK(!queue.try_consume(output));
}

}  // namespace

int main() {
  try {
    test_registry();
    test_failover_and_deduplication();
    test_raw_recorder();
    test_callback_queue();
    std::cout << "ingest_layer_tests: PASS\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "ingest_layer_tests: FAIL: " << error.what() << '\n';
    return 1;
  }
}
