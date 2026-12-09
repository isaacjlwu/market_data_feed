#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunknown-pragmas"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-parameter"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wunused-but-set-variable"
#pragma GCC diagnostic ignored "-Wclass-memaccess"
#pragma GCC diagnostic ignored "-Wtype-limits"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wreorder"
#pragma GCC diagnostic ignored "-Wpessimizing-move"
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#pragma GCC diagnostic ignored "-Wdangling-reference"
#pragma GCC diagnostic ignored "-Wpedantic"

#include "market/ingest/wt_live.h"
#include "market/ingest/callback_queue.h"
#include "market/ingest/raw_recorder.h"
#include "market/ingest/raw_segment_sink.h"

#include "../../third_party/wondertrader/src/Includes/IBaseDataMgr.h"
#include "../../third_party/wondertrader/src/Includes/WTSContractInfo.hpp"
#include "../../third_party/wondertrader/src/Includes/WTSVariant.hpp"
#include "../../third_party/wondertrader/src/Share/DLLHelper.hpp"
#include "../../third_party/wondertrader/src/Share/ModuleHelper.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace {

#ifdef MD_CTP_API_V4
using CtpV4Creator = CThostFtdcMdApi* (*)(const char*, bool, bool, bool);
thread_local CtpV4Creator ctp_v4_creator = nullptr;

CThostFtdcMdApi* create_ctp_v4(const char* path, bool udp, bool multicast) {
  return ctp_v4_creator == nullptr ? nullptr : ctp_v4_creator(path, udp, multicast, true);
}
#endif

class WtDllCompat {
 public:
  static DllHandle load_library(const char* filename) {
    return filename == nullptr ? nullptr : ::dlopen(filename, RTLD_NOW | RTLD_LOCAL);
  }

  static void free_library(DllHandle handle) {
    if (handle != nullptr) ::dlclose(handle);
  }

  static ProcHandle get_symbol(DllHandle handle, const char* name) {
#ifdef MD_CTP_API_V4
    if (handle != nullptr && name != nullptr &&
        std::strcmp(name, "_ZN15CThostFtdcMdApi15CreateFtdcMdApiEPKcbb") == 0) {
      ctp_v4_creator = reinterpret_cast<CtpV4Creator>(
          ::dlsym(handle, "_ZN15CThostFtdcMdApi15CreateFtdcMdApiEPKcbbb"));
      return ctp_v4_creator == nullptr ? nullptr : reinterpret_cast<ProcHandle>(create_ctp_v4);
    }
#endif
    return handle == nullptr ? nullptr : ::dlsym(handle, name);
  }

  static std::string wrap_module(const char* name, const char* unix_prefix = "lib") {
    if (name != nullptr && name[0] == '/') return std::string(name);
    return DLLHelper::wrap_module(name, unix_prefix);
  }
};

const char* wt_live_empty_bin_dir() { return ""; }

}  // namespace

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-parameter"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wunused-but-set-variable"

#include "../../third_party/wondertrader/src/ParserCTP/ParserCTP.h"
#include "../../third_party/wondertrader/src/ParserXTP/ParserXTP.h"

namespace {
class WtTickDataCompat final : public wtp::WTSTickData {
 public:
  static WtTickDataCompat* create(const char* code) {
    auto* value = new WtTickDataCompat();
    value->setCode(code);
    return value;
  }

  void release() override { wtp::WTSObject::release(); }
};
}  // namespace

#define DLLHelper WtDllCompat
#define WTSTickData WtTickDataCompat
#define getBinDir wt_live_empty_bin_dir
#define createParser createParserCTP
#define deleteParser deleteParserCTP
#define write_log write_log_ctp
#define strToTime str_to_time_ctp
#define checkValid check_valid_ctp
#include "../../third_party/wondertrader/src/ParserCTP/ParserCTP.cpp"
#undef checkValid
#undef strToTime
#undef write_log
#undef deleteParser
#undef createParser

#define createParser createParserXTP
#define deleteParser deleteParserXTP
#define write_log write_log_xtp
#define strToTime str_to_time_xtp
#define checkValid check_valid_xtp
#include "../../third_party/wondertrader/src/ParserXTP/ParserXTP.cpp"
#undef checkValid
#undef strToTime
#undef write_log
#undef deleteParser
#undef createParser
#undef getBinDir
#undef WTSTickData
#undef DLLHelper

#pragma GCC diagnostic pop
#pragma GCC diagnostic pop

namespace md {
namespace {

#ifdef MD_CTP_API_V4
constexpr const char* kCtpCreator = "_ZN15CThostFtdcMdApi15CreateFtdcMdApiEPKcbbb";
#else
constexpr const char* kCtpCreator = "_ZN15CThostFtdcMdApi15CreateFtdcMdApiEPKcbb";
#endif
constexpr const char* kXtpCreator = "_ZN3XTP3API8QuoteApi14CreateQuoteApiEhPKc13XTP_LOG_LEVEL";

std::string make_key(const char* first, const char* second) {
  if (first == nullptr || second == nullptr) return {};
  return std::string(first) + "." + second;
}

bool absolute_module(const char* path) {
  return path != nullptr && path[0] == '/';
}

class LiveBaseDataMgr final : public wtp::IBaseDataMgr {
 public:
  LiveBaseDataMgr(InstrumentRegistry& registry,
                  const std::vector<WtLiveInstrument>& instruments, bool stock) {
    for (const auto& instrument : instruments) {
      registry.register_instrument(instrument.exchange, instrument.symbol,
                                   instrument.price_scale, instrument.quantity_scale);
      const std::string product = instrument.product.empty() ? instrument.symbol
                                                             : instrument.product;
      auto* commodity = wtp::WTSCommodityInfo::create(
          product.c_str(), instrument.symbol.c_str(), instrument.exchange.c_str(), "", "");
      commodity->setVolScale(instrument.volume_multiple);
      commodity->setPriceTick(instrument.price_tick);
      commodity->setCategory(stock ? wtp::CC_Stock : wtp::CC_Future);
      commodity->setCoverMode(wtp::CM_None);
      commodity->setPriceMode(wtp::PM_Limit);
      commodity->setTradingMode(stock ? wtp::TM_LongT1 : wtp::TM_Both);
      commodity->setLotsTick(1);
      commodity->setMinLots(1);
      commodity->setSessionInfo(nullptr);
      commodity->setFeeRates(0, 0, 0, true);
      commodity->setMarginRate(0);
      commodity->addCode(instrument.symbol.c_str());

      auto* contract = wtp::WTSContractInfo::create(
          instrument.symbol.c_str(), instrument.symbol.c_str(),
          instrument.exchange.c_str(), product.c_str());
      contract->setCommInfo(commodity);
      contract->setVolumeLimits(std::numeric_limits<std::uint32_t>::max(),
                                std::numeric_limits<std::uint32_t>::max(), 1, 1);
      contract->setFeeRates(0, 0, 0, true);

      commodities_.push_back(commodity);
      contracts_.push_back(contract);
      commodity_by_id_[make_key(instrument.exchange.c_str(), product.c_str())] = commodity;
      contract_by_id_[make_key(instrument.exchange.c_str(), instrument.symbol.c_str())] = contract;
    }
  }

  ~LiveBaseDataMgr() {
    for (auto* contract : contracts_) contract->release();
    for (auto* commodity : commodities_) commodity->release();
  }

  wtp::WTSCommodityInfo* getCommodity(const char* exchgpid) override {
    const auto it = commodity_by_id_.find(exchgpid == nullptr ? "" : exchgpid);
    return it == commodity_by_id_.end() ? nullptr : it->second;
  }

  wtp::WTSCommodityInfo* getCommodity(const char* exchg, const char* pid) override {
    const auto it = commodity_by_id_.find(make_key(exchg, pid));
    return it == commodity_by_id_.end() ? nullptr : it->second;
  }

  wtp::WTSContractInfo* getContract(const char* code, const char* exchg = "",
                                    std::uint32_t = 0) override {
    const auto it = contract_by_id_.find(make_key(exchg, code));
    return it == contract_by_id_.end() ? nullptr : it->second;
  }

  wtp::WTSArray* getContracts(const char* = "", std::uint32_t = 0) override { return nullptr; }
  wtp::WTSSessionInfo* getSession(const char*) override { return nullptr; }
  wtp::WTSSessionInfo* getSessionByCode(const char*, const char* = "") override { return nullptr; }
  wtp::WTSArray* getAllSessions() override { return nullptr; }
  bool isHoliday(const char*, std::uint32_t, bool = false) override { return false; }
  std::uint32_t calcTradingDate(const char*, std::uint32_t date, std::uint32_t,
                                bool = false) override {
    return date;
  }
  std::uint64_t getBoundaryTime(const char*, std::uint32_t, bool = false,
                                bool = true) override {
    return 0;
  }

 private:
  std::unordered_map<std::string, wtp::WTSCommodityInfo*> commodity_by_id_;
  std::unordered_map<std::string, wtp::WTSContractInfo*> contract_by_id_;
  std::vector<wtp::WTSCommodityInfo*> commodities_;
  std::vector<wtp::WTSContractInfo*> contracts_;
};

class LiveSink final : public WtsParserBridge {
 public:
  LiveSink(WtsProjector projector, EventSink event_sink, SessionSink session_sink,
           LiveBaseDataMgr& data)
      : WtsParserBridge(std::move(projector), std::move(event_sink), std::move(session_sink)),
        data_(data) {}

  wtp::IBaseDataMgr* getBaseDataMgr() override { return &data_; }

  void handleOrderDetail(wtp::WTSOrdDtlData* order) override {
    WtsParserBridge::handleOrderDetail(order);
    if (order != nullptr) order->release();
  }

  void handleTransaction(wtp::WTSTransData* trade) override {
    WtsParserBridge::handleTransaction(trade);
    if (trade != nullptr) trade->release();
  }

 private:
  LiveBaseDataMgr& data_;
};

struct XtpSettings {
  std::string host;
  std::string user;
  std::string password;
  std::string local_ip;
  int port{0};
  std::uint32_t heartbeat{0};
  std::uint32_t buffer_size{0};
  XTP_PROTOCOL_TYPE protocol{XTP_PROTOCOL_TCP};
};

}  // namespace

class WtLiveAdapter::Impl {
 public:
  Impl(WtLiveOptions value, EventSink sink)
      : options(std::move(value)),
        data(registry, options.instruments, options.protocol == Protocol::Xtp),
        bridge(WtsProjector(registry, options.protocol, options.source_id,
                            options.utc_offset_minutes),
               [this](const MarketEvent& event) { return enqueue(event); },
               [this](wtp::WTSParserEvent event, std::int32_t) {
                 if (event == wtp::WPE_Connect) {
                   ++front_connections;
                 } else if (event == wtp::WPE_Login) {
                   ++login_events;
                 } else if (event == wtp::WPE_Close) {
                   ++disconnections;
                 }
               },
               data),
        event_sink(std::move(sink)),
        queue(options.queue_capacity) {
    if (options.queue_capacity == 0) throw std::invalid_argument("zero WT live queue capacity");
    if (!options.raw_journal_path.empty()) {
      raw_recorder = std::make_unique<ingest::RawRecorder>(options.raw_journal_path,
                                                           options.raw_queue_capacity,
                                                           sizeof(MarketEvent));
    }
    if (!options.raw_mmap_directory.empty()) {
      std::vector<std::uint32_t> instrument_ids;
      instrument_ids.reserve(options.instruments.size());
      for (const auto& instrument : options.instruments) {
        if (const auto* metadata =
                registry.find(instrument.exchange, instrument.symbol)) {
          instrument_ids.push_back(metadata->id);
        }
      }
      raw_segment_sink = std::make_unique<ingest::RawSegmentSink>(
          options.raw_mmap_directory, options.source_id, options.raw_segment_bytes,
          instrument_ids);
    }
    if (options.protocol == Protocol::Ctp || options.protocol == Protocol::OpenCtp) {
      ctp = std::make_unique<ParserCTP>();
      ctp->registerSpi(&bridge);
    } else if (options.protocol == Protocol::Xtp) {
      xtp = std::make_unique<ParserXTP>();
      xtp->registerSpi(&bridge);
    } else {
      throw std::invalid_argument("unsupported WT live protocol");
    }
  }

  ~Impl() { stop(); }

  bool init(wtp::WTSVariant& config) {
    if (initialized || stopped.load()) return initialized && !stopped.load();
    try {
      if (ctp != nullptr) {
        const char* module = config.getCString("ctpmodule");
        if (!absolute_module(module)) return false;
        DllHandle handle = WtDllCompat::load_library(module);
        if (handle == nullptr) return false;
        const bool valid = WtDllCompat::get_symbol(handle, kCtpCreator) != nullptr;
        WtDllCompat::free_library(handle);
        if (!valid) return false;
        initialized = ctp->init(&config);
      } else {
        initialized = init_xtp(config);
      }
    } catch (...) {
      initialized = false;
    }
    if (!initialized) shutdown_api();
    return initialized;
  }

  bool start() {
    if (stopped.load()) return false;
    if (worker.joinable()) return true;
    worker = std::thread([this] { run(); });
    return true;
  }

  bool connect() {
    if (!initialized || stopped.load() || connected.load()) return connected.load();
    if (!worker.joinable()) return false;
    if (ctp != nullptr) {
      connected = ctp->connect();
      return connected.load();
    }

    if (xtp_api == nullptr) return false;
    if (xtp_settings.heartbeat != 0) xtp_api->SetHeartBeatInterval(xtp_settings.heartbeat);
    if (xtp_settings.buffer_size != 0) xtp_api->SetUDPBufferSize(xtp_settings.buffer_size);
    const int result = xtp_api->Login(
        xtp_settings.host.c_str(), xtp_settings.port, xtp_settings.user.c_str(),
        xtp_settings.password.c_str(), xtp_settings.protocol,
        xtp_settings.local_ip.empty() ? nullptr : xtp_settings.local_ip.c_str());
    connected = result == 0;
    return connected.load() && apply_xtp_subscriptions();
  }

  bool subscribe(const wtp::CodeSet& codes) {
    if (stopped.load()) return false;
    subscriptions.insert(codes.begin(), codes.end());
    if (ctp != nullptr) {
      ctp->subscribe(codes);
      return true;
    }
    return !connected.load() || apply_xtp_subscriptions();
  }

  void stop() {
    bool expected = false;
    if (!stopped.compare_exchange_strong(expected, true)) return;

    shutdown_api();
    if (ctp != nullptr) ctp->registerSpi(nullptr);
    if (xtp != nullptr) xtp->registerSpi(nullptr);

    accepting.store(false, std::memory_order_release);
    if (worker.joinable()) worker.join();
    if (raw_recorder != nullptr) raw_recorder->close();
    if (raw_segment_sink != nullptr) raw_segment_sink->close();
  }

  Capabilities capabilities() const {
    Capabilities result;
    result.depth = options.protocol == Protocol::Xtp ? 10 : 5;
    result.continuity = options.protocol == Protocol::Xtp ? Continuity::Session
                                                           : Continuity::HeartbeatOnly;
    result.supports_snapshot = true;
    result.supports_incremental = options.protocol == Protocol::Xtp;
    result.external_connection = true;
    return result;
  }

  WtLiveStats stats() const {
    return {delivered.load(), bridge.rejected(), bridge.backpressure_failures(), queue.size(),
            front_connections.load(), login_events.load(), disconnections.load(),
            raw_recorder == nullptr ? 0 : raw_recorder->dropped(),
            raw_segment_sink == nullptr ? 0 : raw_segment_sink->dropped()};
  }

  wtp::IParserApi* native_parser() {
    return ctp != nullptr ? static_cast<wtp::IParserApi*>(ctp.get())
                          : static_cast<wtp::IParserApi*>(xtp.get());
  }

  WtLiveOptions options;
  InstrumentRegistry registry;
  LiveBaseDataMgr data;
  LiveSink bridge;
  std::unique_ptr<ParserCTP> ctp;
  std::unique_ptr<ParserXTP> xtp;
  XTP::API::QuoteApi* xtp_api{nullptr};
  DllHandle xtp_module{nullptr};
  XtpSettings xtp_settings;
  wtp::CodeSet subscriptions;
  EventSink event_sink;
  bool initialized{false};
  std::atomic<bool> connected{false};
  std::atomic<bool> stopped{false};
  std::atomic<std::uint64_t> delivered{0};
  std::atomic<std::uint64_t> front_connections{0};
  std::atomic<std::uint64_t> login_events{0};
  std::atomic<std::uint64_t> disconnections{0};

  ingest::CallbackQueue queue;
  std::unique_ptr<ingest::RawRecorder> raw_recorder;
  std::unique_ptr<ingest::RawSegmentSink> raw_segment_sink;
  std::atomic<bool> accepting{true};
  std::thread worker;

 private:
  void shutdown_api() {
    if (ctp != nullptr) ctp->disconnect();
    if (xtp_api != nullptr) {
      if (connected.load()) xtp_api->Logout();
      xtp_api->RegisterSpi(nullptr);
      xtp_api->Release();
      xtp_api = nullptr;
    }
    if (xtp_module != nullptr) {
      WtDllCompat::free_library(xtp_module);
      xtp_module = nullptr;
    }
    connected = false;
  }

  bool enqueue(const MarketEvent& event) {
    if (raw_recorder != nullptr) {
      ingest::RawRecordView raw;
      raw.capture_kind = ingest::CaptureKind::NativeCallback;
      raw.protocol = options.protocol;
      raw.source_id = options.source_id;
      raw.session_id = event.session_id;
      raw.source_sequence = event.source_sequence;
      raw.exchange_time_ns = event.exchange_time_ns;
      raw.receive_time_ns = event.receive_time_ns;
      raw.data = reinterpret_cast<const std::uint8_t*>(&event);
      raw.size = sizeof(event);
      raw_recorder->try_record(raw);
    }
    if (raw_segment_sink != nullptr) {
      raw_segment_sink->record(
          event, SegmentCaptureKind::NativeCallback,
          reinterpret_cast<const std::uint8_t*>(&event), sizeof(event));
    }
    return accepting.load(std::memory_order_acquire) && queue.try_submit(event);
  }

  void run() {
    while (accepting.load(std::memory_order_acquire) || queue.size() != 0) {
      MarketEvent event;
      if (!queue.try_consume(event)) {
        std::this_thread::yield();
        continue;
      }
      if (event_sink) event_sink(event);
      ++delivered;
    }
  }

  bool init_xtp(wtp::WTSVariant& config) {
    const char* module = config.getCString("xtpmodule");
    if (!absolute_module(module)) return false;
    xtp_module = WtDllCompat::load_library(module);
    if (xtp_module == nullptr) return false;
    using Creator = XTP::API::QuoteApi* (*)(std::uint8_t, const char*, XTP_LOG_LEVEL);
    const auto creator = reinterpret_cast<Creator>(WtDllCompat::get_symbol(xtp_module, kXtpCreator));
    if (creator == nullptr) {
      WtDllCompat::free_library(xtp_module);
      xtp_module = nullptr;
      return false;
    }

    const std::uint32_t client_id = config.getUInt32("clientid");
    if (client_id > std::numeric_limits<std::uint8_t>::max()) return false;
    std::string flow_dir = config.getString("flowdir");
    if (flow_dir.empty()) flow_dir = "XTPMDFlow";
    const std::filesystem::path save_path =
        std::filesystem::path(flow_dir) / config.getString("user");
    std::error_code error;
    std::filesystem::create_directories(save_path, error);
    if (error) return false;

    xtp_settings.host = config.getString("host");
    xtp_settings.port = config.getInt32("port");
    xtp_settings.user = config.getString("user");
    xtp_settings.password = config.getString("pass");
    xtp_settings.local_ip = config.getString("local_ip");
    xtp_settings.heartbeat = config.getUInt32("hbinterval");
    xtp_settings.buffer_size = config.getUInt32("buffsize");
    const auto protocol = config.getUInt32("protocol");
    if (protocol != 0 && protocol != XTP_PROTOCOL_TCP && protocol != XTP_PROTOCOL_UDP) return false;
    xtp_settings.protocol = protocol == 0 ? XTP_PROTOCOL_TCP
                                          : static_cast<XTP_PROTOCOL_TYPE>(protocol);

    xtp_api = creator(static_cast<std::uint8_t>(client_id), save_path.string().c_str(),
                      XTP_LOG_LEVEL_FATAL);
    if (xtp_api == nullptr) return false;
    xtp_api->RegisterSpi(xtp.get());
    return true;
  }

  bool apply_xtp_subscriptions() {
    if (xtp_api == nullptr || !connected.load()) return false;
    std::vector<std::string> sh;
    std::vector<std::string> sz;
    for (const auto& code : subscriptions) {
      if (code.compare(0, 4, "SSE.") == 0 && code.size() > 4) {
        sh.push_back(code.substr(4));
      } else if (code.compare(0, 5, "SZSE.") == 0 && code.size() > 5) {
        sz.push_back(code.substr(5));
      } else {
        return false;
      }
    }
    return subscribe_xtp_group(sh, XTP_EXCHANGE_SH) && subscribe_xtp_group(sz, XTP_EXCHANGE_SZ);
  }

  bool subscribe_xtp_group(std::vector<std::string>& codes, XTP_EXCHANGE_TYPE exchange) {
    if (codes.empty()) return true;
    std::vector<char*> pointers;
    pointers.reserve(codes.size());
    for (auto& code : codes) pointers.push_back(code.data());
    const int count = static_cast<int>(pointers.size());
    return xtp_api->SubscribeMarketData(pointers.data(), count, exchange) == 0 &&
           xtp_api->SubscribeTickByTick(pointers.data(), count, exchange) == 0;
  }
};

WtLiveAdapter::WtLiveAdapter(WtLiveOptions options, EventSink event_sink)
    : impl_(std::make_unique<Impl>(std::move(options), std::move(event_sink))) {}
WtLiveAdapter::~WtLiveAdapter() = default;
bool WtLiveAdapter::init(wtp::WTSVariant& parser_config) { return impl_->init(parser_config); }
bool WtLiveAdapter::start() { return impl_->start(); }
bool WtLiveAdapter::connect() { return impl_->connect(); }
bool WtLiveAdapter::subscribe(const wtp::CodeSet& full_codes) { return impl_->subscribe(full_codes); }
void WtLiveAdapter::stop() { impl_->stop(); }
bool WtLiveAdapter::initialized() const noexcept { return impl_->initialized; }
bool WtLiveAdapter::connected() const noexcept { return impl_->connected.load(); }
Capabilities WtLiveAdapter::capabilities() const noexcept { return impl_->capabilities(); }
WtLiveStats WtLiveAdapter::stats() const { return impl_->stats(); }
wtp::IParserApi* WtLiveAdapter::native_parser() noexcept { return impl_->native_parser(); }

}  // namespace md
