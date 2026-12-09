#pragma once

#include "market/event.h"
#include "market/ingest/instrument_registry.h"

#include "IParserApi.h"
#include "WTSDataDef.hpp"

#include <cstdint>
#include <functional>
#include <string>

namespace md {

class WtsProjector {
 public:
  WtsProjector(InstrumentRegistry& registry, Protocol protocol, std::uint16_t source_id,
               int utc_offset_minutes = 480);

  NormalizationResult project(wtp::WTSTickData& tick, MarketEvent& event) const;
  NormalizationResult project(wtp::WTSOrdDtlData& order, MarketEvent& event) const;
  NormalizationResult project(wtp::WTSOrdQueData& queue, MarketEvent& event) const;
  NormalizationResult project(wtp::WTSTransData& trade, MarketEvent& event) const;

 private:
  NormalizationResult begin(const char* exchange, const char* symbol, EventKind kind,
                            std::uint32_t action_date, std::uint32_t action_time,
                            MarketEvent& event) const;

  InstrumentRegistry& registry_;
  Protocol protocol_;
  std::uint16_t source_id_;
  int utc_offset_minutes_;
};

class WtsParserBridge : public wtp::IParserSpi {
 public:
  using EventSink = std::function<bool(const MarketEvent&)>;
  using SessionSink = std::function<void(wtp::WTSParserEvent, std::int32_t)>;

  WtsParserBridge(WtsProjector projector, EventSink event_sink, SessionSink session_sink = {});

  void handleEvent(wtp::WTSParserEvent event, std::int32_t error_code) override;
  void handleSymbolList(const wtp::WTSArray*) override {}
  void handleQuote(wtp::WTSTickData* quote, std::uint32_t) override;
  void handleOrderQueue(wtp::WTSOrdQueData* queue) override;
  void handleOrderDetail(wtp::WTSOrdDtlData* order) override;
  void handleTransaction(wtp::WTSTransData* trade) override;
  void handleParserLog(wtp::WTSLogLevel, const char*) override;
  wtp::IBaseDataMgr* getBaseDataMgr() override { return nullptr; }

  std::uint64_t rejected() const noexcept { return rejected_; }
  std::uint64_t backpressure_failures() const noexcept { return backpressure_failures_; }

 private:
  void emit(const MarketEvent& event);
  template <typename T> void normalize_and_emit(T* value);

  WtsProjector projector_;
  EventSink event_sink_;
  SessionSink session_sink_;
  std::uint64_t rejected_{0};
  std::uint64_t backpressure_failures_{0};
};

}  // namespace md
