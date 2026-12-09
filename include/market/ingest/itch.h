#pragma once

#include "market/event.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

namespace md {

inline constexpr std::size_t kItchScanBufferSize = 1024 * 1024;

struct ItchMessage {
  char type{0};
  bool known{false};
  std::uint16_t message_length{0};
  std::uint16_t stock_locate{0};
  std::uint16_t tracking_number{0};
  std::uint64_t timestamp{0};
  std::uint64_t record_offset{0};
  std::uint64_t record_index{0};

  std::array<char, 8> stock{};
  std::array<char, 4> mpid{};
  std::array<char, 4> attribution{};
  std::array<char, 2> issue_sub_type{};
  std::array<char, 4> reason{};
  char event_code{0};
  char market_category{0};
  char financial_status_indicator{0};
  char round_lots_only{0};
  char issue_classification{0};
  char authenticity{0};
  char short_sale_threshold_indicator{0};
  char ipo_flag{0};
  char luld_reference_price_tier{0};
  char etp_flag{0};
  char inverse_indicator{0};
  char trading_state{0};
  char reserved{0};
  char reg_sho_action{0};
  char primary_market_maker{0};
  char market_maker_mode{0};
  char market_participant_state{0};
  char breached_level{0};
  char ipo_release_qualifier{0};
  char market_code{0};
  char operational_halt_action{0};
  char buy_sell_indicator{0};
  char printable{0};
  char cross_type{0};
  char imbalance_direction{0};
  char price_variation_indicator{0};
  char interest_flag{0};
  char open_eligibility_status{0};

  std::uint32_t round_lot_size{0};
  std::uint32_t etp_leverage_factor{0};
  std::uint32_t ipo_release_time{0};
  std::uint32_t ipo_price{0};
  std::uint64_t level1{0};
  std::uint64_t level2{0};
  std::uint64_t level3{0};
  std::uint32_t auction_collar_reference_price{0};
  std::uint32_t upper_auction_collar_price{0};
  std::uint32_t lower_auction_collar_price{0};
  std::uint32_t auction_collar_extension{0};
  std::uint64_t order_reference{0};
  std::uint64_t new_order_reference{0};
  std::uint64_t match_number{0};
  std::uint64_t shares{0};
  std::uint32_t executed_shares{0};
  std::uint32_t canceled_shares{0};
  std::uint32_t price{0};
  std::uint32_t execution_price{0};
  std::uint32_t cross_price{0};
  std::uint64_t paired_shares{0};
  std::uint64_t imbalance_shares{0};
  std::uint32_t far_price{0};
  std::uint32_t near_price{0};
  std::uint32_t current_reference_price{0};
  std::uint32_t minimum_allowable_price{0};
  std::uint32_t maximum_allowable_price{0};
  std::uint32_t near_execution_price{0};
  std::uint64_t near_execution_time{0};
  std::uint32_t lower_price_range_collar{0};
  std::uint32_t upper_price_range_collar{0};
};

enum class ItchErrorCode : std::uint8_t { InvalidLength = 1, TruncatedFrame = 2 };

struct ItchError {
  ItchErrorCode code{ItchErrorCode::InvalidLength};
  char type{0};
  std::uint16_t expected_length{0};
  std::uint16_t declared_length{0};
  std::uint64_t record_offset{0};
  std::uint64_t record_index{0};
  std::uint64_t available_bytes{0};
};

struct ItchStats {
  std::uint64_t records{0};
  std::uint64_t messages{0};
  std::uint64_t unknown_messages{0};
  std::uint64_t length_errors{0};
  std::uint64_t truncated_frames{0};
  std::uint64_t bytes_consumed{0};
  std::uint64_t trailing_bytes{0};
  std::array<std::uint64_t, 256> type_counts{};
  std::array<std::uint64_t, 256> length_error_counts{};

  std::uint64_t count(char type) const;
  std::uint64_t length_errors_for(char type) const;
};

class ItchParser {
 public:
  using MessageCallback = std::function<void(const ItchMessage&)>;
  using EventCallback = std::function<void(const MarketEvent&)>;
  using ErrorCallback = std::function<void(const ItchError&)>;

  explicit ItchParser(MessageCallback message_callback = {},
                      EventCallback event_callback = {},
                      ErrorCallback error_callback = {});

  // Returns the number of consumed bytes. A nonzero record limit can stop a feed
  // at a record boundary; remaining input belongs to the caller.
  std::size_t feed(const void* data, std::size_t size);
  bool finish();
  void reset();

  void set_record_limit(std::uint64_t limit);
  bool limit_reached() const;
  std::size_t buffered_bytes() const;
  const ItchStats& stats() const;

  static std::size_t expected_message_size(char type);

 private:
  void process_payload(const std::uint8_t* payload, std::uint16_t size,
                       std::uint64_t record_offset, std::uint64_t record_index);
  void clear_frame();

  MessageCallback message_callback_;
  EventCallback event_callback_;
  ErrorCallback error_callback_;
  ItchStats stats_;
  std::uint64_t record_limit_{0};
  std::uint64_t frame_offset_{0};
  std::array<std::uint8_t, 2> prefix_{};
  std::size_t prefix_size_{0};
  std::uint16_t declared_size_{0};
  bool has_length_{false};
  std::vector<std::uint8_t> payload_;
};

bool project_itch_message(const ItchMessage& message, MarketEvent& event);

struct ItchScanSummary {
  bool ok{false};
  bool complete{false};
  bool limit_reached{false};
  std::uint64_t bytes_read{0};
  std::uint64_t events{0};
  ItchStats stats{};
  std::string error;
};

ItchScanSummary scan_itch_file(
    const std::string& path, std::uint64_t record_limit = 0,
    ItchParser::MessageCallback message_callback = {},
    ItchParser::EventCallback event_callback = {},
    ItchParser::ErrorCallback error_callback = {});

}  // namespace md
