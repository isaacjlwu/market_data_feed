#pragma once

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunknown-pragmas"
#pragma GCC diagnostic ignored "-Wunused-parameter"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wclass-memaccess"
#pragma GCC diagnostic ignored "-Wtype-limits"
#pragma GCC diagnostic ignored "-Wsign-compare"
#include "market/ingest/wts_bridge.h"
#pragma GCC diagnostic pop

#include "market/mmap_journal.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace md {

struct WtLiveInstrument {
  std::string exchange;
  std::string symbol;
  std::string product;
  std::uint32_t price_scale{10000};
  std::uint32_t quantity_scale{1};
  double price_tick{0.0001};
  std::uint32_t volume_multiple{1};
};

struct WtLiveOptions {
  Protocol protocol{Protocol::Ctp};
  std::uint16_t source_id{1};
  int utc_offset_minutes{480};
  std::size_t queue_capacity{1024};
  std::string raw_journal_path;
  std::size_t raw_queue_capacity{1024};
  std::string raw_mmap_directory;
  std::uint64_t raw_segment_bytes{kMmapSegmentDefaultBytes};
  std::vector<WtLiveInstrument> instruments;
};

struct WtLiveStats {
  std::uint64_t delivered{0};
  std::uint64_t rejected{0};
  std::uint64_t backpressure_failures{0};
  std::size_t pending{0};
  std::uint64_t front_connections{0};
  std::uint64_t login_events{0};
  std::uint64_t disconnections{0};
  std::uint64_t raw_dropped{0};
  std::uint64_t raw_mmap_dropped{0};
};

class WtLiveAdapter {
 public:
  using EventSink = std::function<void(const MarketEvent&)>;

  WtLiveAdapter(WtLiveOptions options, EventSink event_sink);
  ~WtLiveAdapter();

  WtLiveAdapter(const WtLiveAdapter&) = delete;
  WtLiveAdapter& operator=(const WtLiveAdapter&) = delete;

  bool init(wtp::WTSVariant& parser_config);
  bool start();
  bool connect();
  bool subscribe(const wtp::CodeSet& full_codes);
  void stop();

  bool initialized() const noexcept;
  bool connected() const noexcept;
  Capabilities capabilities() const noexcept;
  WtLiveStats stats() const;

  // Exposes the real parser only so offline tests can inject native API callbacks.
  wtp::IParserApi* native_parser() noexcept;

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md
