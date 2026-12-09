#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace md {

inline constexpr std::size_t kMaxDepth = 10;
inline constexpr std::int64_t kUnavailableSequence = -1;

enum class Protocol : std::uint8_t {
  Custom = 0,
  Ctp = 1,
  OpenCtp = 2,
  Xtp = 3,
  Itch = 4,
  Fix = 5,
  CmeMdp = 6,
  NyseArca = 7,
  Femas = 8,
  Esunny = 9,
  WebSocket = 10,
  Http = 11,
};
enum class EventKind : std::uint8_t { Quote = 0, Trade = 1, OrderBookDelta = 2, Order = 3, InstrumentState = 4, Session = 5, Heartbeat = 6 };
enum class Continuity : std::uint8_t { Strict = 0, Session = 1, HeartbeatOnly = 2, OfflineOrder = 3 };
enum class Side : std::uint8_t { Unknown = 0, Buy = 1, Sell = 2 };
enum class SessionState : std::uint8_t { Disconnected = 0, Connecting = 1, Synchronizing = 2, Streaming = 3, Closed = 4, Error = 5 };
enum class OrderAction : std::uint8_t { Unknown = 0, Add = 1, Cancel = 2, Execute = 3, Delete = 4, Replace = 5 };
enum class UpdateAction : std::uint8_t { New = 0, Change = 1, Delete = 2 };

struct MarketEvent {
  Protocol protocol{Protocol::Custom};
  EventKind kind{EventKind::Quote};
  Continuity continuity{Continuity::HeartbeatOnly};
  SessionState session_state{SessionState::Streaming};
  std::uint16_t source_id{0};
  std::uint16_t flags{0};
  std::uint32_t instrument_id{0};
  std::uint32_t channel_id{0};
  std::uint32_t price_scale{10000};
  std::uint32_t quantity_scale{1};
  std::uint32_t amount_scale{100};
  std::uint64_t session_id{0};
  std::uint64_t local_sequence{0};
  std::int64_t source_sequence{kUnavailableSequence};
  std::int64_t exchange_time_ns{kUnavailableSequence};
  std::int64_t receive_time_ns{0};
  std::int64_t send_mono_ns{kUnavailableSequence};
  std::int64_t preprocess_time_ns{kUnavailableSequence};
  std::int64_t dispatch_time_ns{kUnavailableSequence};
  std::int64_t consume_time_ns{kUnavailableSequence};
  std::uint64_t record_offset{0};
  std::uint64_t record_index{0};

  std::int64_t last_price{0};
  std::int64_t open_price{0};
  std::int64_t high_price{0};
  std::int64_t low_price{0};
  std::int64_t pre_close_price{0};
  std::int64_t upper_limit_price{0};
  std::int64_t lower_limit_price{0};
  std::int64_t total_volume{0};
  std::int64_t total_turnover{0};
  std::int64_t open_interest{0};
  std::uint8_t depth{0};
  Side side{Side::Unknown};
  OrderAction order_action{OrderAction::Unknown};
  UpdateAction update_action{UpdateAction::New};
  std::array<std::int64_t, kMaxDepth> bid_prices{};
  std::array<std::int64_t, kMaxDepth> ask_prices{};
  std::array<std::int64_t, kMaxDepth> bid_quantities{};
  std::array<std::int64_t, kMaxDepth> ask_quantities{};
  std::array<std::int64_t, 50> queue_volumes{};
  std::int64_t trade_price{0};
  std::int64_t trade_quantity{0};
  std::int64_t order_price{0};
  std::int64_t order_quantity{0};
  std::uint64_t order_reference{0};
  std::uint64_t new_order_reference{0};
  std::uint64_t bid_order_reference{0};
  std::uint64_t ask_order_reference{0};
  std::uint64_t tracking_number{0};
  std::uint16_t stock_locate{0};
  char state_code{0};
  char entry_type{0};
  char flags_code[4]{};
};

static_assert(std::is_standard_layout_v<MarketEvent>);
static_assert(std::is_trivially_copyable_v<MarketEvent>);

struct Capabilities {
  std::uint8_t depth{0};
  Continuity continuity{Continuity::HeartbeatOnly};
  bool supports_snapshot{false};
  bool supports_incremental{false};
  bool supports_recovery{false};
  bool external_connection{false};
};

struct NormalizationResult {
  bool accepted{true};
  std::uint32_t error_code{0};
};

}  // namespace md
