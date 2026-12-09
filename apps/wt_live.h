#pragma once

#include "market/ingest/wt_live.h"
#include "market/mmap_journal.h"
#include "market/control/alerts.h"
#include "market/control/metrics.h"
#include "market/distribution/dispatcher.h"
#include "market/preprocess/core.h"
#include "market/storage/hot_cache.h"
#include "market/storage/journal.h"

namespace md {

struct WtRuntimeOptions {
  WtLiveOptions live{};
  preprocess::PreprocessorConfig preprocess{};
  distribution::DispatcherOptions dispatcher{};
  storage::HotCacheConfig hot_cache{};
  std::string normalized_journal_path;
  std::size_t normalized_journal_queue_capacity{4096};
  std::string normalized_mmap_directory;
  std::uint64_t normalized_segment_bytes{kMmapSegmentDefaultBytes};
  bool normalized_mmap_preload{true};
  control::ControlConfig control{};
  control::AlertOptions alerts{};
};

struct WtRuntimeStats {
  std::uint64_t delivered{0};
  std::uint64_t rejected{0};
  std::uint64_t backpressure_failures{0};
  std::size_t pending{0};
  std::uint64_t front_connections{0};
  std::uint64_t login_events{0};
  std::uint64_t disconnections{0};
  std::uint64_t raw_dropped{0};
  std::uint64_t raw_mmap_dropped{0};
  std::uint64_t preprocessed{0};
  std::uint64_t preprocess_rejected{0};
  std::uint64_t preprocess_dropped{0};
  std::uint64_t dispatched{0};
  std::uint64_t control_dropped{0};
  std::uint64_t cached{0};
  std::uint64_t cache_rejected{0};
  std::uint64_t consumer_dropped{0};
  std::uint64_t consumer_overruns{0};
  std::uint64_t alert_dropped{0};
  std::uint64_t mmap_dropped{0};
  JournalStats journal{};
};

class WtLiveRuntime {
 public:
  using EventSink = WtLiveAdapter::EventSink;
  using AlertSink = control::AlertManager::Callback;

  WtLiveRuntime(WtRuntimeOptions options, EventSink event_sink, AlertSink alert_sink = {});
  ~WtLiveRuntime();

  WtLiveRuntime(const WtLiveRuntime&) = delete;
  WtLiveRuntime& operator=(const WtLiveRuntime&) = delete;

  bool init(wtp::WTSVariant& parser_config);
  bool start();
  bool connect();
  bool subscribe(const wtp::CodeSet& full_codes);
  void stop();

  bool connected() const noexcept;
  WtRuntimeStats stats() const;
  wtp::IParserApi* native_parser() noexcept;

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md
