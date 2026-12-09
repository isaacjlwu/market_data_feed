#include "market/ingest/instrument_registry.h"

#include <chrono>
#include <stdexcept>

namespace md {

std::string InstrumentRegistry::key(std::string_view exchange, std::string_view symbol) {
  std::string result;
  result.reserve(exchange.size() + symbol.size() + 1);
  result.append(exchange).push_back('.');
  result.append(symbol);
  return result;
}

std::uint32_t InstrumentRegistry::register_instrument(std::string exchange, std::string symbol,
                                                       std::uint32_t price_scale,
                                                       std::uint32_t quantity_scale) {
  if (exchange.empty() || symbol.empty() || price_scale == 0 || quantity_scale == 0) {
    throw std::invalid_argument("invalid instrument metadata");
  }
  const auto map_key = key(exchange, symbol);
  if (const auto it = ids_.find(map_key); it != ids_.end()) {
    return it->second;
  }
  if (by_id_.size() >= UINT32_MAX) {
    throw std::overflow_error("instrument id space exhausted");
  }
  const auto id = static_cast<std::uint32_t>(by_id_.size() + 1);
  ids_.emplace(map_key, id);
  by_id_.push_back({id, std::move(exchange), std::move(symbol), price_scale, quantity_scale});
  return id;
}

const InstrumentMetadata* InstrumentRegistry::find(std::string_view exchange,
                                                   std::string_view symbol) const {
  const auto it = ids_.find(key(exchange, symbol));
  return it == ids_.end() ? nullptr : &by_id_[it->second - 1];
}

const InstrumentMetadata* InstrumentRegistry::find(std::uint32_t id) const {
  return id == 0 || id > by_id_.size() ? nullptr : &by_id_[id - 1];
}

namespace {
std::int64_t days_from_civil(int year, unsigned month, unsigned day) {
  year -= month <= 2;
  const int era = (year >= 0 ? year : year - 399) / 400;
  const unsigned yoe = static_cast<unsigned>(year - era * 400);
  const unsigned doy = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1;
  const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  return static_cast<std::int64_t>(era) * 146097 + static_cast<int>(doe) - 719468;
}
bool leap(int year) { return year % 4 == 0 && (year % 100 != 0 || year % 400 == 0); }
}  // namespace

std::int64_t wts_time_to_epoch_ns(std::uint32_t date, std::uint32_t time_ms,
                                  int utc_offset_minutes) {
  const int year = static_cast<int>(date / 10000);
  const unsigned month = (date / 100) % 100;
  const unsigned day = date % 100;
  static constexpr unsigned days_in_month[] = {0,31,28,31,30,31,30,31,31,30,31,30,31};
  if (year < 1970 || month < 1 || month > 12 || day < 1 ||
      day > days_in_month[month] + (month == 2 && leap(year) ? 1U : 0U)) {
    return kUnavailableSequence;
  }
  const unsigned hour = time_ms / 10000000;
  const unsigned minute = (time_ms / 100000) % 100;
  const unsigned second = (time_ms / 1000) % 100;
  const unsigned millis = time_ms % 1000;
  if (hour > 23 || minute > 59 || second > 59) {
    return kUnavailableSequence;
  }
  const auto seconds = days_from_civil(year, month, day) * 86400 +
                       static_cast<std::int64_t>(hour) * 3600 + minute * 60 + second -
                       static_cast<std::int64_t>(utc_offset_minutes) * 60;
  return seconds * 1000000000LL + static_cast<std::int64_t>(millis) * 1000000LL;
}

}  // namespace md
