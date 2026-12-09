#pragma once

#include "market/event.h"

#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace md {

struct InstrumentMetadata {
  std::uint32_t id{0};
  std::string exchange;
  std::string symbol;
  std::uint32_t price_scale{10000};
  std::uint32_t quantity_scale{1};
};

class InstrumentRegistry {
 public:
  std::uint32_t register_instrument(std::string exchange, std::string symbol,
                                    std::uint32_t price_scale = 10000,
                                    std::uint32_t quantity_scale = 1);
  const InstrumentMetadata* find(std::string_view exchange, std::string_view symbol) const;
  const InstrumentMetadata* find(std::uint32_t id) const;
  std::size_t size() const noexcept { return by_id_.size(); }

 private:
  static std::string key(std::string_view exchange, std::string_view symbol);

  std::unordered_map<std::string, std::uint32_t> ids_;
  std::vector<InstrumentMetadata> by_id_;
};

std::int64_t wts_time_to_epoch_ns(std::uint32_t action_date, std::uint32_t action_time_ms,
                                  int utc_offset_minutes = 480);

}  // namespace md
