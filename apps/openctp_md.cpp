#include "market/live/config.h"
#include "market/live/protocol.h"
#include "market/live/shm_spsc.h"
#include "market/mmap_journal.h"

#include "ThostFtdcMdApi.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace {

volatile std::sig_atomic_t g_stop = 0;

extern "C" void handle_stop_signal(int) noexcept { g_stop = 1; }

struct Settings {
  std::string front_address{};
  std::string broker_id{};
  std::string user_id{};
  std::string password{};
  std::string flow_path{};
  std::filesystem::path raw_journal_dir{};
  std::string exchange_id{};
  std::vector<std::string> instruments{};
  std::size_t queue_capacity{live::kTickCapacity};
  std::uint64_t segment_bytes{md::kMmapSegmentDefaultBytes};
};

template <std::size_t N>
std::string_view fixed_text(const char (&value)[N]) noexcept {
  std::size_t size = 0;
  while (size < N && value[size] != '\0') ++size;
  return std::string_view(value, size);
}

template <std::size_t N>
void copy_text(char (&destination)[N], std::string_view source) noexcept {
  static_assert(N > 0);
  const std::size_t count = std::min(source.size(), N - 1);
  if (count != 0) std::memcpy(destination, source.data(), count);
  destination[count] = '\0';
}

void validate_length(std::string_view value, std::size_t capacity,
                     std::string_view key) {
  if (value.size() >= capacity) {
    throw std::runtime_error(std::string(key) + " is too long");
  }
}

Settings load_settings(const std::string& path) {
  const live::Config config(path);
  Settings settings;
  settings.front_address = config.get("md.front_address");
  settings.broker_id = config.get("md.broker_id");
  settings.user_id = config.get("md.user_id");
  settings.password = config.get("md.password");
  settings.flow_path = config.get("md.flow_path");
  settings.raw_journal_dir =
      config.get("md.raw_journal_dir", "/dev/shm/quant_live_md_raw");
  settings.exchange_id = config.get("md.exchange_id");
  settings.instruments = config.list("md.instruments");
  settings.queue_capacity =
      config.number<std::size_t>("md.queue_capacity", live::kTickCapacity);
  settings.segment_bytes = config.number<std::uint64_t>(
      "md.segment_bytes", md::kMmapSegmentDefaultBytes);

  validate_length(settings.broker_id, sizeof(TThostFtdcBrokerIDType), "md.broker_id");
  validate_length(settings.user_id, sizeof(TThostFtdcUserIDType), "md.user_id");
  validate_length(settings.password, sizeof(TThostFtdcPasswordType), "md.password");
  validate_length(settings.exchange_id, sizeof(live::NormalizedTick::exchange),
                  "md.exchange_id");
  if (settings.instruments.size() >
      static_cast<std::size_t>(std::numeric_limits<int>::max())) {
    throw std::runtime_error("too many md.instruments");
  }
  for (const auto& instrument : settings.instruments) {
    validate_length(instrument, sizeof(live::NormalizedTick::instrument),
                    "md.instruments entry");
  }

  std::error_code error;
  std::filesystem::create_directories(settings.flow_path, error);
  if (error) {
    throw std::runtime_error("cannot create md.flow_path: " + error.message());
  }
  const char separator = std::filesystem::path::preferred_separator;
  if (settings.flow_path.back() != separator) settings.flow_path.push_back(separator);
  return settings;
}

bool parse_digits(std::string_view text, int& value) noexcept {
  if (text.empty()) return false;
  int parsed = 0;
  for (const char digit : text) {
    if (digit < '0' || digit > '9') return false;
    parsed = parsed * 10 + (digit - '0');
  }
  value = parsed;
  return true;
}

std::int64_t exchange_time_ns(const CThostFtdcDepthMarketDataField& field) noexcept {
  std::string_view date = fixed_text(field.ActionDay);
  if (date.size() != 8) date = fixed_text(field.TradingDay);
  const std::string_view time = fixed_text(field.UpdateTime);
  if (date.size() != 8 || time.size() != 8 || time[2] != ':' || time[5] != ':') {
    return md::kUnavailableSequence;
  }

  int year = 0;
  int month = 0;
  int day = 0;
  int hour = 0;
  int minute = 0;
  int second = 0;
  if (!parse_digits(date.substr(0, 4), year) ||
      !parse_digits(date.substr(4, 2), month) ||
      !parse_digits(date.substr(6, 2), day) ||
      !parse_digits(time.substr(0, 2), hour) ||
      !parse_digits(time.substr(3, 2), minute) ||
      !parse_digits(time.substr(6, 2), second) || hour > 23 || minute > 59 ||
      second > 59 || field.UpdateMillisec < 0 || field.UpdateMillisec > 999) {
    return md::kUnavailableSequence;
  }

  const std::chrono::year_month_day calendar_date{
      std::chrono::year{year}, std::chrono::month{static_cast<unsigned int>(month)},
      std::chrono::day{static_cast<unsigned int>(day)}};
  if (!calendar_date.ok()) return md::kUnavailableSequence;
  const auto days = std::chrono::sys_days{calendar_date}.time_since_epoch();
  const std::int64_t midnight_seconds = static_cast<std::int64_t>(
      std::chrono::duration_cast<std::chrono::seconds>(days).count());
  constexpr std::int64_t kChinaUtcOffsetSeconds = 8 * 60 * 60;
  const std::int64_t local_seconds = static_cast<std::int64_t>(hour) * 3600 +
                                     static_cast<std::int64_t>(minute) * 60 + second;
  return (midnight_seconds + local_seconds - kChinaUtcOffsetSeconds) *
             1'000'000'000LL +
         static_cast<std::int64_t>(field.UpdateMillisec) * 1'000'000LL;
}

std::int64_t realtime_now_ns() noexcept {
  return static_cast<std::int64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

bool is_error(const CThostFtdcRspInfoField* info) noexcept {
  return info != nullptr && info->ErrorID != 0;
}

std::string error_description(const CThostFtdcRspInfoField* info) {
  if (info == nullptr) return "missing response info";
  return "error_id=" + std::to_string(info->ErrorID) + ", message=" +
         std::string(fixed_text(info->ErrorMsg));
}

struct TransparentStringHash : std::hash<std::string_view> {
  using is_transparent = void;
};

class OpenCtpMdSpi final : public CThostFtdcMdSpi {
 public:
  OpenCtpMdSpi(const Settings& settings, live::ShmWriter<live::NormalizedTick>& queue)
      : settings_(settings), queue_(queue), instrument_names_(settings.instruments) {
    md::SegmentJournalOptions journal_options;
    journal_options.directory = settings_.raw_journal_dir;
    journal_options.segment_bytes = settings_.segment_bytes;
    instrument_states_.reserve(instrument_names_.size());
    subscription_pointers_.reserve(instrument_names_.size());
    for (std::size_t index = 0; index < instrument_names_.size(); ++index) {
      const auto& instrument = instrument_names_[index];
      InstrumentState state;
      state.id = static_cast<std::uint32_t>(index + 1);
      state.writer = std::make_unique<md::SegmentJournalWriter>(
          journal_options, md::SegmentStreamKind::Raw, kSourceId, state.id);
      if (!state.writer->ok()) {
        throw std::runtime_error("cannot open raw journal for " + instrument + ": " +
                                 state.writer->last_error());
      }
      if (!instrument_indices_.emplace(instrument, index).second) {
        throw std::runtime_error("duplicate md.instruments entry: " + instrument);
      }
      instrument_states_.push_back(std::move(state));
      subscription_pointers_.push_back(instrument_names_[index].data());
    }
  }

  void set_api(CThostFtdcMdApi* api) noexcept { api_ = api; }

  bool running() const noexcept { return running_.load(std::memory_order_acquire); }
  bool failed() const noexcept { return failed_.load(std::memory_order_acquire); }

  void stop() noexcept { running_.store(false, std::memory_order_release); }

  std::string fatal_error() const {
    const std::lock_guard<std::mutex> lock(fatal_mutex_);
    return fatal_error_;
  }

  void OnFrontConnected() override {
    std::clog << "[openctp_md] front connected; sending login" << std::endl;
    if (api_ == nullptr) {
      fail("front connected without an API instance");
      return;
    }
    CThostFtdcReqUserLoginField request{};
    copy_text(request.BrokerID, settings_.broker_id);
    copy_text(request.UserID, settings_.user_id);
    copy_text(request.Password, settings_.password);
    const int result = api_->ReqUserLogin(&request, ++request_id_);
    if (result != 0) fail("ReqUserLogin failed with return code " + std::to_string(result));
  }

  void OnFrontDisconnected(int reason) override {
    std::cerr << "[openctp_md] front disconnected, reason=" << reason
              << "; waiting for SDK reconnect" << std::endl;
  }

  void OnHeartBeatWarning(int elapsed_seconds) override {
    std::cerr << "[openctp_md] heartbeat warning, elapsed_seconds=" << elapsed_seconds
              << std::endl;
  }

  void OnRspUserLogin(CThostFtdcRspUserLoginField* response,
                      CThostFtdcRspInfoField* info, int, bool is_last) override {
    if (is_error(info)) {
      fail("login failed: " + error_description(info));
      return;
    }
    if (!is_last) return;
    if (response == nullptr) {
      fail("login succeeded without a response payload");
      return;
    }
    if (api_ == nullptr) {
      fail("login response without an API instance");
      return;
    }
    std::clog << "[openctp_md] login succeeded; subscribing " << instrument_names_.size()
              << " instruments" << std::endl;
    const int result = api_->SubscribeMarketData(
        subscription_pointers_.data(), static_cast<int>(subscription_pointers_.size()));
    if (result != 0) {
      fail("SubscribeMarketData failed with return code " + std::to_string(result));
    }
  }

  void OnRspSubMarketData(CThostFtdcSpecificInstrumentField* instrument,
                          CThostFtdcRspInfoField* info, int, bool is_last) override {
    if (is_error(info)) {
      std::string name = instrument == nullptr
                             ? std::string("<unknown>")
                             : std::string(fixed_text(instrument->InstrumentID));
      fail("subscription failed for " + name + ": " + error_description(info));
      return;
    }
    if (is_last) std::clog << "[openctp_md] subscription responses complete" << std::endl;
  }

  void OnRspError(CThostFtdcRspInfoField* info, int request_id, bool) override {
    fail("request " + std::to_string(request_id) +
         " failed: " + error_description(info));
  }

  void OnRtnDepthMarketData(CThostFtdcDepthMarketDataField* field) override {
    try {
      const std::int64_t callback_mono_ns = live::monotonic_now_ns();
      if (field == nullptr || !running()) return;
      const std::string_view instrument = fixed_text(field->InstrumentID);
      const auto found = instrument_indices_.find(instrument);
      if (found == instrument_indices_.end()) {
        fail("received unsubscribed or invalid instrument: " + std::string(instrument));
        return;
      }
      InstrumentState& state = instrument_states_[found->second];
      const std::uint64_t tick_id = ++tick_id_;
      const std::uint64_t instrument_sequence = ++state.sequence;
      const std::int64_t source_time_ns = exchange_time_ns(*field);

      md::RawFrameView raw;
      raw.source_id = kSourceId;
      raw.instrument_id = state.id;
      raw.protocol = md::Protocol::OpenCtp;
      raw.capture_kind = md::SegmentCaptureKind::NativeCallback;
      raw.exchange_time_ns = source_time_ns;
      raw.receive_time_ns = realtime_now_ns();
      raw.local_sequence = tick_id;
      raw.payload = std::span<const std::uint8_t>(
          reinterpret_cast<const std::uint8_t*>(field), sizeof(*field));
      if (!state.writer->append(raw)) {
        const std::string detail = state.writer->last_error().empty()
                                       ? "unknown append error"
                                       : state.writer->last_error();
        fail("raw journal append failed for " + std::string(instrument) + ": " + detail);
        return;
      }

      live::NormalizedTick tick;
      tick.tick_id = tick_id;
      tick.instrument_sequence = instrument_sequence;
      tick.callback_mono_ns = callback_mono_ns;
      tick.exchange_time_ns = source_time_ns;
      copy_text(tick.instrument, instrument);
      const std::string_view exchange = fixed_text(field->ExchangeID);
      copy_text(tick.exchange, exchange.empty() ? std::string_view(settings_.exchange_id)
                                                : exchange);
      copy_text(tick.update_time, fixed_text(field->UpdateTime));
      tick.update_millisec = static_cast<std::int32_t>(field->UpdateMillisec);
      tick.bid_volume = static_cast<std::int32_t>(field->BidVolume1);
      tick.ask_volume = static_cast<std::int32_t>(field->AskVolume1);
      tick.last_price = field->LastPrice;
      tick.bid_price = field->BidPrice1;
      tick.ask_price = field->AskPrice1;
      tick.upper_limit = field->UpperLimitPrice;
      tick.lower_limit = field->LowerLimitPrice;
      tick.open_interest = field->OpenInterest;
      tick.turnover = field->Turnover;
      tick.volume = static_cast<std::int64_t>(field->Volume);
      publish(tick);
    } catch (const std::exception& error) {
      fail(std::string("market data callback failed: ") + error.what());
    } catch (...) {
      fail("market data callback failed with an unknown exception");
    }
  }

 private:
  struct InstrumentState {
    std::uint32_t id{0};
    std::uint64_t sequence{0};
    std::unique_ptr<md::SegmentJournalWriter> writer{};
  };

  void publish(live::NormalizedTick& tick) {
    constexpr std::size_t kMaxPushAttempts = 10'000;
    for (std::size_t attempt = 0; attempt < kMaxPushAttempts; ++attempt) {
      tick.published_mono_ns = live::monotonic_now_ns();
      if (queue_.try_push(tick)) return;
      if (attempt + 1 != kMaxPushAttempts) std::this_thread::yield();
    }
    fail("tick SHM queue remained full after bounded spin; tick_id=" +
         std::to_string(tick.tick_id));
  }

  void fail(std::string message) noexcept {
    try {
      {
        const std::lock_guard<std::mutex> lock(fatal_mutex_);
        if (fatal_error_.empty()) fatal_error_ = message;
      }
      std::cerr << "[openctp_md] fatal: " << message << std::endl;
    } catch (...) {
    }
    failed_.store(true, std::memory_order_release);
    running_.store(false, std::memory_order_release);
  }

  static constexpr std::uint16_t kSourceId =
      static_cast<std::uint16_t>(md::Protocol::OpenCtp);

  const Settings& settings_;
  live::ShmWriter<live::NormalizedTick>& queue_;
  CThostFtdcMdApi* api_{nullptr};
  std::vector<std::string> instrument_names_{};
  std::vector<char*> subscription_pointers_{};
  std::vector<InstrumentState> instrument_states_{};
  std::unordered_map<std::string, std::size_t, TransparentStringHash, std::equal_to<>>
      instrument_indices_{};
  std::uint64_t tick_id_{0};
  int request_id_{0};
  std::atomic<bool> running_{true};
  std::atomic<bool> failed_{false};
  mutable std::mutex fatal_mutex_{};
  std::string fatal_error_{};
};

struct ApiDeleter {
  void operator()(CThostFtdcMdApi* api) const noexcept {
    if (api == nullptr) return;
    api->RegisterSpi(nullptr);
    api->Release();
  }
};

using ApiPointer = std::unique_ptr<CThostFtdcMdApi, ApiDeleter>;

void unlink_stale_tick_queue() {
  if (::shm_unlink(live::kTickQueue) != 0 && errno != ENOENT) {
    throw std::runtime_error("shm_unlink " + std::string(live::kTickQueue) + ": " +
                             std::strerror(errno));
  }
}

class TickQueueCleanup {
 public:
  ~TickQueueCleanup() {
    if (::shm_unlink(live::kTickQueue) != 0 && errno != ENOENT) {
      const int error = errno;
      std::cerr << "[openctp_md] shm_unlink failed: " << std::strerror(error) << std::endl;
    }
  }
};

int run(const std::string& config_path) {
  if (std::signal(SIGINT, handle_stop_signal) == SIG_ERR ||
      std::signal(SIGTERM, handle_stop_signal) == SIG_ERR) {
    throw std::runtime_error("cannot install signal handlers");
  }

  Settings settings = load_settings(config_path);
  unlink_stale_tick_queue();
  live::ShmWriter<live::NormalizedTick> queue(live::kTickQueue,
                                               settings.queue_capacity);
  const TickQueueCleanup queue_cleanup;
  OpenCtpMdSpi spi(settings, queue);
  ApiPointer api(CThostFtdcMdApi::CreateFtdcMdApi(settings.flow_path.c_str()));
  if (api == nullptr) throw std::runtime_error("CreateFtdcMdApi failed");
  spi.set_api(api.get());
  api->RegisterSpi(&spi);
  api->RegisterFront(settings.front_address.data());
  api->Init();
  std::clog << "[openctp_md] initialized; tick queue=" << live::kTickQueue
            << ", raw_journal_dir=" << settings.raw_journal_dir << std::endl;

  while (g_stop == 0 && spi.running()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  spi.stop();
  const bool failed = spi.failed();
  api.reset();
  if (failed) {
    std::cerr << "[openctp_md] stopped: " << spi.fatal_error() << std::endl;
    return 1;
  }
  std::clog << "[openctp_md] stopped" << std::endl;
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc != 2) {
    std::cerr << "usage: openctp_md <config.ini>" << std::endl;
    return 2;
  }
  try {
    return run(argv[1]);
  } catch (const std::exception& error) {
    std::cerr << "[openctp_md] startup/runtime failure: " << error.what() << std::endl;
    return 1;
  }
}
