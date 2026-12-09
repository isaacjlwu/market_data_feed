#include "wt_live.h"

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpessimizing-move"
#pragma GCC diagnostic ignored "-Wunused-variable"
#include "WTSVariant.hpp"
#pragma GCC diagnostic pop

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace {

volatile std::sig_atomic_t interrupted = 0;
extern "C" void on_signal(int) { interrupted = 1; }

struct VariantHolder {
  VariantHolder() : value(wtp::WTSVariant::createObject()) {}
  ~VariantHolder() {
    if (value != nullptr) value->release();
  }
  VariantHolder(const VariantHolder&) = delete;
  VariantHolder& operator=(const VariantHolder&) = delete;
  VariantHolder(VariantHolder&& other) noexcept : value(std::exchange(other.value, nullptr)) {}
  VariantHolder& operator=(VariantHolder&&) = delete;
  wtp::WTSVariant* value;
};

struct Configuration {
  VariantHolder parser;
  md::WtRuntimeOptions options;
};

std::string trim(std::string value) {
  const auto first = value.find_first_not_of(" \t\r");
  if (first == std::string::npos) return {};
  const auto last = value.find_last_not_of(" \t\r");
  return value.substr(first, last - first + 1);
}

std::vector<std::string> split(const std::string& value) {
  std::vector<std::string> fields;
  std::size_t begin = 0;
  while (true) {
    const auto end = value.find(',', begin);
    fields.push_back(trim(value.substr(begin, end == std::string::npos ? end : end - begin)));
    if (end == std::string::npos) return fields;
    begin = end + 1;
  }
}

template <typename T>
T unsigned_number(const std::string& text) {
  static_assert(std::is_unsigned_v<T>);
  unsigned long long value = 0;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
  if (text.empty() || result.ec != std::errc{} || result.ptr != text.data() + text.size() ||
      value > std::numeric_limits<T>::max()) {
    throw std::runtime_error("invalid unsigned configuration");
  }
  return static_cast<T>(value);
}

int signed_number(const std::string& text) {
  int value = 0;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
  if (text.empty() || result.ec != std::errc{} || result.ptr != text.data() + text.size()) {
    throw std::runtime_error("invalid signed configuration");
  }
  return value;
}

double positive_number(const std::string& text) {
  char* end = nullptr;
  const double value = std::strtod(text.c_str(), &end);
  if (text.empty() || end != text.c_str() + text.size() || !(value > 0) ||
      !std::isfinite(value)) {
    throw std::runtime_error("invalid floating configuration");
  }
  return value;
}

template <typename T>
T nonnegative_number(const std::string& text) {
  static_assert(std::is_signed_v<T>);
  T value = 0;
  const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
  if (text.empty() || result.ec != std::errc{} || result.ptr != text.data() + text.size() ||
      value < 0) {
    throw std::runtime_error("invalid nonnegative configuration");
  }
  return value;
}

bool boolean(const std::string& text) {
  if (text == "true" || text == "1" || text == "yes" || text == "on") return true;
  if (text == "false" || text == "0" || text == "no" || text == "off") return false;
  throw std::runtime_error("invalid boolean configuration");
}

md::WtLiveInstrument parse_instrument(const std::string& name, const std::string& value) {
  const auto separator = name.find('.');
  if (separator == std::string::npos || separator == 0 || separator + 1 == name.size()) {
    throw std::runtime_error("invalid instrument name");
  }
  const auto fields = split(value);
  if (fields.size() < 4 || fields.size() > 5) {
    throw std::runtime_error("invalid instrument fields");
  }
  md::WtLiveInstrument instrument;
  instrument.exchange = name.substr(0, separator);
  instrument.symbol = name.substr(separator + 1);
  instrument.product = fields.size() == 5 && !fields[4].empty() ? fields[4] : instrument.symbol;
  instrument.price_scale = unsigned_number<std::uint32_t>(fields[0]);
  instrument.quantity_scale = unsigned_number<std::uint32_t>(fields[1]);
  instrument.price_tick = positive_number(fields[2]);
  instrument.volume_multiple = unsigned_number<std::uint32_t>(fields[3]);
  if (instrument.price_scale == 0 || instrument.quantity_scale == 0 ||
      instrument.volume_multiple == 0) {
    throw std::runtime_error("zero instrument scale");
  }
  return instrument;
}

bool known_section(const std::string& section) {
  return section == "parser" || section == "instruments" || section == "preprocess" ||
         section == "distribution" || section == "storage" || section == "control";
}

void apply_layer_configuration(Configuration& configuration, const std::string& section,
                               const std::string& key, const std::string& value) {
  auto& options = configuration.options;
  if (section == "preprocess") {
    if (key == "source_capacity") {
      options.preprocess.source_capacity = unsigned_number<std::size_t>(value);
    } else if (key == "reorder_window") {
      options.preprocess.reorder_window = unsigned_number<std::size_t>(value);
    } else if (key == "instrument_capacity") {
      options.preprocess.instrument_capacity = unsigned_number<std::size_t>(value);
    } else if (key == "enforce_exchange_receive_order") {
      options.preprocess.validation.enforce_exchange_receive_order = boolean(value);
    } else if (key == "reject_crossed_book") {
      options.preprocess.validation.reject_crossed_book = boolean(value);
    } else if (key == "max_time_skew_ns") {
      options.preprocess.divergence.max_time_skew_ns = nonnegative_number<std::int64_t>(value);
    } else if (key == "compare_exchange_time") {
      options.preprocess.divergence.compare_exchange_time = boolean(value);
    } else {
      throw std::runtime_error("unknown preprocess configuration");
    }
    return;
  }
  if (section == "distribution") {
    if (key == "message_capacity") {
      options.dispatcher.message_capacity = unsigned_number<std::size_t>(value);
    } else if (key == "consumer_capacity") {
      options.dispatcher.consumer_capacity = unsigned_number<std::size_t>(value);
    } else {
      throw std::runtime_error("unknown distribution configuration");
    }
    return;
  }
  if (section == "storage") {
    if (key == "event_capacity") {
      options.hot_cache.event_capacity = unsigned_number<std::size_t>(value);
    } else if (key == "instrument_capacity") {
      options.hot_cache.instrument_capacity = unsigned_number<std::size_t>(value);
    } else if (key == "retention_ns") {
      options.hot_cache.retention_ns = nonnegative_number<std::int64_t>(value);
    } else if (key == "journal") {
      options.normalized_journal_path = value;
    } else if (key == "journal_queue_capacity") {
      options.normalized_journal_queue_capacity = unsigned_number<std::size_t>(value);
    } else if (key == "mmap_dir") {
      options.normalized_mmap_directory = value;
    } else if (key == "mmap_segment_mb") {
      options.normalized_segment_bytes =
          unsigned_number<std::uint64_t>(value) * 1024 * 1024;
    } else if (key == "mmap_preload") {
      options.normalized_mmap_preload = boolean(value);
    } else {
      throw std::runtime_error("unknown storage configuration");
    }
    return;
  }
  if (section == "control") {
    auto& thresholds = options.control.alerts;
    if (key == "disconnect_ns") {
      thresholds.disconnect_ns = unsigned_number<std::uint64_t>(value);
    } else if (key == "message_loss") {
      thresholds.message_loss = unsigned_number<std::uint64_t>(value);
    } else if (key == "latency_p99_ns") {
      thresholds.latency_p99_ns = unsigned_number<std::uint64_t>(value);
    } else if (key == "latency_p999_ns") {
      thresholds.latency_p999_ns = unsigned_number<std::uint64_t>(value);
    } else if (key == "overruns") {
      thresholds.overruns = unsigned_number<std::uint64_t>(value);
    } else if (key == "queue_highwater_percent") {
      thresholds.queue_highwater_percent = unsigned_number<std::uint32_t>(value);
    } else if (key == "alert_queue_capacity") {
      options.alerts.queue_capacity = unsigned_number<std::size_t>(value);
    } else if (key == "pause_source_on_disconnect") {
      options.alerts.pause_source_on_disconnect = boolean(value);
    } else if (key == "pause_source_on_loss") {
      options.alerts.pause_source_on_loss = boolean(value);
    } else if (key == "pause_consumer_on_latency") {
      options.alerts.pause_consumer_on_latency = boolean(value);
    } else if (key == "pause_consumer_on_overrun") {
      options.alerts.pause_consumer_on_overrun = boolean(value);
    } else {
      throw std::runtime_error("unknown control configuration");
    }
    return;
  }
  throw std::runtime_error("configuration outside section");
}

Configuration load_configuration(const std::string& path) {
  std::ifstream input(path);
  if (!input) throw std::runtime_error("configuration open failed");
  Configuration result;
  std::string section;
  std::string line;
  while (std::getline(input, line)) {
    line = trim(std::move(line));
    if (line.empty() || line[0] == '#' || line[0] == ';') continue;
    if (line.front() == '[' && line.back() == ']') {
      section = trim(line.substr(1, line.size() - 2));
      if (!known_section(section)) throw std::runtime_error("unknown configuration section");
      continue;
    }
    const auto separator = line.find('=');
    if (separator == std::string::npos) throw std::runtime_error("invalid configuration line");
    const auto key = trim(line.substr(0, separator));
    const auto value = trim(line.substr(separator + 1));
    if (key.empty()) throw std::runtime_error("empty configuration key");
    if (section == "parser") {
      result.parser.value->append(key.c_str(), value.c_str());
    } else if (section == "instruments") {
      result.options.live.instruments.push_back(parse_instrument(key, value));
    } else if (section.empty()) {
      throw std::runtime_error("configuration outside section");
    } else {
      apply_layer_configuration(result, section, key, value);
    }
  }
  if (!input.eof()) throw std::runtime_error("configuration read failed");

  const auto& config = *result.parser.value;
  const std::string type = config.getString("type");
  if (type == "ctp") {
    result.options.live.protocol = md::Protocol::Ctp;
  } else if (type == "openctp") {
    result.options.live.protocol = md::Protocol::OpenCtp;
  } else if (type == "xtp") {
    result.options.live.protocol = md::Protocol::Xtp;
  } else {
    throw std::runtime_error("invalid parser type");
  }
  if (config.has("source_id")) {
    result.options.live.source_id = unsigned_number<std::uint16_t>(config.getString("source_id"));
  }
  if (config.has("queue_capacity")) {
    result.options.live.queue_capacity =
        unsigned_number<std::size_t>(config.getString("queue_capacity"));
  }
  if (config.has("utc_offset_minutes")) {
    result.options.live.utc_offset_minutes = signed_number(config.getString("utc_offset_minutes"));
  }
  if (config.has("raw_journal")) {
    result.options.live.raw_journal_path = config.getString("raw_journal");
  }
  if (config.has("raw_queue_capacity")) {
    result.options.live.raw_queue_capacity =
        unsigned_number<std::size_t>(config.getString("raw_queue_capacity"));
  }
  if (config.has("raw_mmap_dir")) {
    result.options.live.raw_mmap_directory = config.getString("raw_mmap_dir");
  }
  if (config.has("raw_segment_mb")) {
    result.options.live.raw_segment_bytes =
        unsigned_number<std::uint64_t>(config.getString("raw_segment_mb")) * 1024 * 1024;
  }
  return result;
}

const char* protocol_name(md::Protocol protocol) {
  switch (protocol) {
    case md::Protocol::Ctp: return "ctp";
    case md::Protocol::OpenCtp: return "openctp";
    case md::Protocol::Xtp: return "xtp";
    default: return "unknown";
  }
}

std::int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}

double scaled(std::int64_t value, std::uint32_t scale) {
  return static_cast<double>(value) / static_cast<double>(scale);
}

class SampleCollector {
 public:
  SampleCollector(const std::vector<md::WtLiveInstrument>& instruments, bool enabled)
      : enabled_(enabled) {
    for (std::size_t index = 0; index < instruments.size(); ++index) {
      const auto& instrument = instruments[index];
      names_.emplace(static_cast<std::uint32_t>(index + 1),
                     instrument.exchange + "." + instrument.symbol);
    }
  }

  void on_event(const md::MarketEvent& event) {
    if (!enabled_) return;
    const auto observed = now_ns();
    const auto dispatch = std::max<std::int64_t>(0, observed - event.receive_time_ns);
    const auto source_age = event.exchange_time_ns == md::kUnavailableSequence
                                ? md::kUnavailableSequence
                                : event.receive_time_ns - event.exchange_time_ns;
    dispatch_ns_.push_back(dispatch);
    if (source_age != md::kUnavailableSequence) source_age_ns_.push_back(source_age);

    std::string name = "instrument_" + std::to_string(event.instrument_id);
    if (const auto it = names_.find(event.instrument_id); it != names_.end()) name = it->second;
    ++counts_[name];
    if (samples_.size() < 3) samples_.push_back({event, name, dispatch, source_age});
  }

  void print() const {
    if (!enabled_) return;
    std::cout << std::setprecision(12)
              << "{\"sample_summary\":{\"events\":" << dispatch_ns_.size() << ",\"symbols\":{";
    bool first = true;
    for (const auto& [name, count] : counts_) {
      if (!first) std::cout << ',';
      first = false;
      std::cout << '"' << name << "\":" << count;
    }
    std::cout << "}";
    print_latencies("dispatch_ns", dispatch_ns_);
    print_latencies("source_age_ns", source_age_ns_);
    std::cout << "}}\n";
    for (std::size_t index = 0; index < samples_.size(); ++index) print_sample(index, samples_[index]);
  }

 private:
  struct Sample {
    md::MarketEvent event;
    std::string name;
    std::int64_t dispatch;
    std::int64_t source_age;
  };

  static void print_latencies(const char* name, const std::vector<std::int64_t>& input) {
    std::cout << ",\"" << name << "\":";
    if (input.empty()) {
      std::cout << "null";
      return;
    }
    std::vector<std::int64_t> values = input;
    std::sort(values.begin(), values.end());
    const auto at = [&values](double probability) {
      const auto rank =
          static_cast<std::size_t>(std::ceil(probability * static_cast<double>(values.size())));
      return values[rank - 1];
    };
    std::cout << "{\"min\":" << values.front() << ",\"p50\":" << at(0.50)
              << ",\"p95\":" << at(0.95) << ",\"p99\":" << at(0.99)
              << ",\"max\":" << values.back() << '}';
  }

  template <std::size_t N>
  static void print_array(const std::array<std::int64_t, N>& values, std::size_t count,
                          std::uint32_t scale) {
    std::cout << '[';
    for (std::size_t i = 0; i < count; ++i) {
      if (i != 0) std::cout << ',';
      std::cout << scaled(values[i], scale);
    }
    std::cout << ']';
  }

  static void print_sample(std::size_t index, const Sample& sample) {
    const auto& event = sample.event;
    const auto depth = std::min<std::size_t>(event.depth, md::kMaxDepth);
    std::cout << "{\"sample\":" << (index + 1) << ",\"symbol\":\"" << sample.name
              << "\",\"kind\":\"quote\",\"exchange_time_ns\":" << event.exchange_time_ns
              << ",\"receive_time_ns\":" << event.receive_time_ns
              << ",\"dispatch_ns\":" << sample.dispatch
              << ",\"source_age_ns\":" << sample.source_age
              << ",\"last\":" << scaled(event.last_price, event.price_scale)
              << ",\"open\":" << scaled(event.open_price, event.price_scale)
              << ",\"high\":" << scaled(event.high_price, event.price_scale)
              << ",\"low\":" << scaled(event.low_price, event.price_scale)
              << ",\"pre_close\":" << scaled(event.pre_close_price, event.price_scale)
              << ",\"upper_limit\":" << scaled(event.upper_limit_price, event.price_scale)
              << ",\"lower_limit\":" << scaled(event.lower_limit_price, event.price_scale)
              << ",\"volume\":" << scaled(event.total_volume, event.quantity_scale)
              << ",\"turnover\":" << scaled(event.total_turnover, event.amount_scale)
              << ",\"open_interest\":" << scaled(event.open_interest, event.quantity_scale)
              << ",\"bid\":";
    print_array(event.bid_prices, depth, event.price_scale);
    std::cout << ",\"ask\":";
    print_array(event.ask_prices, depth, event.price_scale);
    std::cout << ",\"bid_qty\":";
    print_array(event.bid_quantities, depth, event.quantity_scale);
    std::cout << ",\"ask_qty\":";
    print_array(event.ask_quantities, depth, event.quantity_scale);
    std::cout << "}\n";
  }

  bool enabled_;
  std::unordered_map<std::uint32_t, std::string> names_;
  std::unordered_map<std::string, std::uint64_t> counts_;
  std::vector<std::int64_t> dispatch_ns_;
  std::vector<std::int64_t> source_age_ns_;
  std::vector<Sample> samples_;
};

const char* alert_kind_name(md::control::AlertKind kind) {
  switch (kind) {
    case md::control::AlertKind::Disconnect: return "disconnect";
    case md::control::AlertKind::Loss: return "loss";
    case md::control::AlertKind::Latency: return "latency";
    case md::control::AlertKind::Resource: return "resource";
    case md::control::AlertKind::Divergence: return "divergence";
    case md::control::AlertKind::Overrun: return "overrun";
  }
  return "unknown";
}

void print_alert(const md::control::AlertEvent& alert) {
  std::cout << "{\"alert\":\"" << alert_kind_name(alert.kind)
            << "\",\"active\":" << (alert.active ? "true" : "false")
            << ",\"source_id\":" << alert.source_id
            << ",\"consumer_id\":" << alert.consumer_id
            << ",\"observed\":" << alert.observed << ",\"threshold\":" << alert.threshold
            << ",\"action\":" << static_cast<unsigned>(alert.action) << "}\n";
}

void print_status(const md::WtLiveRuntime& adapter, md::Protocol protocol, bool online,
                  bool was_initialized, bool was_connected, bool ok,
                  const char* error = nullptr) {
  const auto stats = adapter.stats();
  std::cout << "{\"ok\":" << (ok ? "true" : "false")
            << ",\"mode\":\"" << (online ? "connect" : "dry-run")
            << "\",\"protocol\":\"" << protocol_name(protocol)
            << "\",\"initialized\":" << (was_initialized ? "true" : "false")
            << ",\"connected\":" << (was_connected ? "true" : "false")
            << ",\"delivered\":" << stats.delivered << ",\"rejected\":" << stats.rejected
            << ",\"backpressure\":" << stats.backpressure_failures
            << ",\"front_connections\":" << stats.front_connections
            << ",\"login_events\":" << stats.login_events
            << ",\"disconnections\":" << stats.disconnections
            << ",\"raw_dropped\":" << stats.raw_dropped
            << ",\"raw_mmap_dropped\":" << stats.raw_mmap_dropped
            << ",\"pending\":" << stats.pending
            << ",\"preprocessed\":" << stats.preprocessed
            << ",\"preprocess_rejected\":" << stats.preprocess_rejected
            << ",\"preprocess_dropped\":" << stats.preprocess_dropped
            << ",\"dispatched\":" << stats.dispatched
            << ",\"control_dropped\":" << stats.control_dropped
            << ",\"cached\":" << stats.cached
            << ",\"cache_rejected\":" << stats.cache_rejected
            << ",\"consumer_dropped\":" << stats.consumer_dropped
            << ",\"consumer_overruns\":" << stats.consumer_overruns
            << ",\"alert_dropped\":" << stats.alert_dropped
            << ",\"mmap_dropped\":" << stats.mmap_dropped
            << ",\"journal_accepted\":" << stats.journal.accepted
            << ",\"journal_written\":" << stats.journal.written
            << ",\"journal_dropped\":" << stats.journal.dropped
            << ",\"journal_batches\":" << stats.journal.batches
            << ",\"journal_checkpoints\":" << stats.journal.checkpoints
            << ",\"journal_pending\":" << stats.journal.pending
            << ",\"journal_queue_capacity\":" << stats.journal.queue_capacity
            << ",\"journal_closed\":" << (stats.journal.closed ? "true" : "false")
            << ",\"journal_failed\":" << (stats.journal.failed ? "true" : "false")
            << ",\"journal_error_code\":" << stats.journal.error_code;
  if (error != nullptr) std::cout << ",\"error\":\"" << error << '"';
  std::cout << "}\n";
}

int run(const std::string& path, bool online, bool sample) {
  auto configuration = load_configuration(path);
  SampleCollector collector(configuration.options.live.instruments, sample);
  md::WtLiveRuntime adapter(
      configuration.options,
      [&collector](const md::MarketEvent& event) { collector.on_event(event); }, print_alert);
  if (!adapter.init(*configuration.parser.value)) {
    print_status(adapter, configuration.options.live.protocol, online, false, false, false,
                 "init_failed");
    return 1;
  }
  const bool was_initialized = true;
  if (!adapter.start()) {
    print_status(adapter, configuration.options.live.protocol, online, was_initialized, false, false,
                 "start_failed");
    adapter.stop();
    return 1;
  }

  wtp::CodeSet codes;
  for (const auto& instrument : configuration.options.live.instruments) {
    codes.insert(instrument.exchange + "." + instrument.symbol);
  }
  if (!adapter.subscribe(codes)) {
    adapter.stop();
    print_status(adapter, configuration.options.live.protocol, online, was_initialized, false, false,
                 "subscribe_failed");
    return 1;
  }
  if (online && !adapter.connect()) {
    adapter.stop();
    print_status(adapter, configuration.options.live.protocol, online, was_initialized, false, false,
                 "connect_failed");
    return 1;
  }
  const bool was_connected = adapter.connected();
  if (online) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(sample ? 30 : 60);
    while (!interrupted && std::chrono::steady_clock::now() < deadline &&
           (sample || adapter.stats().delivered == 0)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
  }
  adapter.stop();
  const auto stats = adapter.stats();
  const bool ok = !online || (was_connected && stats.delivered > 0);
  print_status(adapter, configuration.options.live.protocol, online, was_initialized, was_connected, ok,
               ok ? nullptr : "no_market_data");
  collector.print();
  return ok ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 2 || argc > 3) {
    std::cerr << "usage: wt_live_check <config.ini> [--dry-run|--connect|--sample]\n"
                 "instrument: EXCHG.CODE=price_scale,quantity_scale,price_tick,volume_multiple[,product]\n";
    return 2;
  }
  bool online = false;
  bool sample = false;
  if (argc == 3) {
    const std::string_view mode(argv[2]);
    if (mode == "--connect" || mode == "--sample") {
      online = true;
      sample = mode == "--sample";
    } else if (mode != "--dry-run") {
      std::cerr << "usage: wt_live_check <config.ini> [--dry-run|--connect|--sample]\n";
      return 2;
    }
  }
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  try {
    return run(argv[1], online, sample);
  } catch (...) {
    std::cout << "{\"ok\":false,\"error\":\"config_error\"}\n";
    return 2;
  }
}
