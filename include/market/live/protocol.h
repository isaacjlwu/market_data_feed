#pragma once

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace live {

inline constexpr std::uint32_t kProtocolVersion = 1;
inline constexpr char kTickQueue[] = "/quant_live_ticks_v1";
inline constexpr char kIntentQueue[] = "/quant_live_intents_v1";
inline constexpr char kRiskQueue[] = "/quant_live_risk_v1";
inline constexpr char kOrderEventQueue[] = "/quant_live_order_events_v1";
inline constexpr std::size_t kTickCapacity = 4096;
inline constexpr std::size_t kOrderCapacity = 1024;

// Provenance of NormalizedTick::wire_arrival_mono_ns. Lets downstream latency
// statistics (e.g. oms T2O) distinguish how the wire-arrival timestamp was
// obtained, because the SDK and DPDK paths capture it from different sources
// and clock domains.
enum class ArrivalMode : std::uint8_t {
  None = 0,        // No wire timestamp available.
  SdkKernel = 1,   // eBPF TC ingress software timestamp (or sender NIC HW RX ts).
  DpdkHardware = 2, // NIC hardware RX timestamp via DPDK rte_eth_timesync_read_rx_timestamp.
  DpdkSoftware = 3  // Software stamp taken right after rte_eth_rx_burst() returned.
                    // No wire time: measures poll->publish only, for NICs without PTP.
};

struct NormalizedTick {
  std::uint64_t tick_id{0};
  std::uint64_t instrument_sequence{0};
  std::int64_t callback_mono_ns{0};
  std::int64_t published_mono_ns{0};
  std::int64_t exchange_time_ns{0};
  char instrument[32]{};
  char exchange[16]{};
  char update_time[16]{};
  std::int32_t update_millisec{0};
  std::int32_t bid_volume{0};
  std::int32_t ask_volume{0};
  std::int32_t reserved{0};
  double last_price{0};
  double bid_price{0};
  double ask_price{0};
  double upper_limit{0};
  double lower_limit{0};
  double open_interest{0};
  double turnover{0};
  std::int64_t volume{0};
  // Market-data packet arrival at the physical NIC, on CLOCK_MONOTONIC.
  // SDK path: eBPF TC ingress timestamp. DPDK path: calibrated NIC HW RX ts.
  // 0 means unavailable; downstream must not treat it as a valid start point.
  std::int64_t wire_arrival_mono_ns{0};
  std::uint8_t arrival_mode{static_cast<std::uint8_t>(ArrivalMode::None)};
  std::uint8_t reserved_wire[7]{};
};

enum class Side : std::uint8_t { Buy = 1, Sell = 2 };
enum class Offset : std::uint8_t { Open = 1, Close = 2, CloseToday = 3, CloseYesterday = 4 };
enum class TimeInForce : std::uint8_t { GFD = 1, IOC = 2 };

struct OrderIntent {
  std::uint64_t tick_id{0};
  std::uint64_t instrument_sequence{0};
  std::uint64_t order_id{0};
  std::int64_t market_published_mono_ns{0};
  std::int64_t strategy_read_mono_ns{0};
  std::int64_t strategy_published_mono_ns{0};
  char instrument[32]{};
  char exchange[16]{};
  double price{0};
  double upper_limit{0};
  double lower_limit{0};
  std::int32_t quantity{0};
  Side side{Side::Buy};
  Offset offset{Offset::Open};
  TimeInForce time_in_force{TimeInForce::IOC};
  std::uint8_t reserved[5]{};
};

struct RiskDecision {
  OrderIntent intent{};
  std::int64_t risk_read_mono_ns{0};
  std::int64_t risk_published_mono_ns{0};
  std::uint8_t approved{0};
  std::uint8_t reason_code{0};
  std::uint16_t reserved{0};
  char reason[128]{};
};

enum class OrderEventType : std::uint8_t {
  Submitted = 1,
  SendFailed = 2,
  Accepted = 3,
  Rejected = 4,
  PartiallyFilled = 5,
  Filled = 6,
  Canceled = 7,
  PositionSnapshot = 20,
};

struct OrderEvent {
  std::uint64_t tick_id{0};
  std::uint64_t instrument_sequence{0};
  std::uint64_t order_id{0};
  std::int64_t send_enter_mono_ns{0};
  std::int64_t send_return_mono_ns{0};
  std::int64_t callback_mono_ns{0};
  OrderEventType type{OrderEventType::Submitted};
  std::uint8_t reserved0[7]{};
  char instrument[32]{};
  char order_ref[13]{};
  char order_sys_id[24]{};
  std::int64_t position{0};
  std::int64_t cumulative_quantity{0};
  std::int64_t leaves_quantity{0};
  std::int64_t last_quantity{0};
  double last_price{0};
  char text[128]{};
};

static_assert(std::is_trivially_copyable_v<NormalizedTick>);
static_assert(std::is_trivially_copyable_v<OrderIntent>);
static_assert(std::is_trivially_copyable_v<RiskDecision>);
static_assert(std::is_trivially_copyable_v<OrderEvent>);
static_assert(std::is_standard_layout_v<NormalizedTick>);
static_assert(std::is_standard_layout_v<OrderIntent>);
static_assert(std::is_standard_layout_v<RiskDecision>);
static_assert(std::is_standard_layout_v<OrderEvent>);

}  // namespace live
