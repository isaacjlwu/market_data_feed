#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace md::distribution {

inline constexpr std::size_t kMulticastHeaderSize = 40;
inline constexpr std::size_t kMulticastDatagramSize = kMulticastHeaderSize + sizeof(MarketEvent);

struct SequencedEvent {
  std::uint64_t epoch{0};
  std::uint32_t stream_id{0};
  std::uint64_t sequence{0};
  MarketEvent event{};
};

struct GapRequest {
  std::uint64_t epoch{0};
  std::uint32_t stream_id{0};
  std::uint64_t first_sequence{0};
  std::uint64_t last_sequence{0};
};

struct MulticastPublisherConfig {
  std::string group{"239.255.0.1"};
  std::uint16_t port{0};
  std::string interface_address{"0.0.0.0"};
  std::uint64_t epoch{1};
  std::uint32_t stream_id{0};
  std::uint64_t first_sequence{1};
  std::uint8_t ttl{1};
  bool loopback{true};
};

struct MulticastReorderConfig {
  std::uint64_t epoch{0};  // Zero adopts the first observed epoch.
  std::uint32_t stream_id{0};
  std::size_t window_size{64};
  std::uint64_t first_sequence{1};
};

struct MulticastSubscriberConfig {
  std::string group{"239.255.0.1"};
  std::uint16_t port{0};  // Zero requests an ephemeral port, exposed by local_port().
  std::string interface_address{"0.0.0.0"};
  MulticastReorderConfig reorder{};
};

enum class MulticastAcceptStatus : std::uint8_t {
  Accepted = 0,
  Buffered = 1,
  Duplicate = 2,
  OutOfWindow = 3,
  Invalid = 4,
  Ignored = 5,
};

struct MulticastAcceptResult {
  MulticastAcceptStatus status{MulticastAcceptStatus::Invalid};
  std::size_t delivered{0};
};

struct MulticastStats {
  std::uint64_t valid_datagrams{0};
  std::uint64_t delivered_events{0};
  std::uint64_t duplicates{0};
  std::uint64_t invalid_datagrams{0};
  std::uint64_t ignored_datagrams{0};
  std::uint64_t out_of_window{0};
};

// Writes one versioned, big-endian header followed by the fixed MarketEvent
// representation. The CRC covers all header fields before crc32 and the event.
std::size_t encode_multicast_datagram(std::uint64_t epoch, std::uint32_t stream_id,
                                      std::uint64_t sequence, const MarketEvent& event,
                                      std::uint8_t* output, std::size_t capacity) noexcept;
std::vector<std::uint8_t> make_multicast_datagram(std::uint64_t epoch, std::uint32_t stream_id,
                                                  std::uint64_t sequence,
                                                  const MarketEvent& event);

class MulticastReorderWindow {
 public:
  explicit MulticastReorderWindow(MulticastReorderConfig config);
  ~MulticastReorderWindow();

  MulticastReorderWindow(const MulticastReorderWindow&) = delete;
  MulticastReorderWindow& operator=(const MulticastReorderWindow&) = delete;

  // Appends newly contiguous events to delivered. Buffered gaps are bounded by
  // window_size and can be turned into NACK descriptions with gap_requests().
  // receive_time_ns > 0 overrides the event's receive timestamp with the local
  // kernel receive time before buffering.
  MulticastAcceptResult accept(const std::uint8_t* datagram, std::size_t size,
                               std::vector<SequencedEvent>& delivered,
                               std::int64_t receive_time_ns = 0);
  MulticastAcceptResult accept(const std::vector<std::uint8_t>& datagram,
                               std::vector<SequencedEvent>& delivered,
                               std::int64_t receive_time_ns = 0) {
    return accept(datagram.data(), datagram.size(), delivered, receive_time_ns);
  }

  std::vector<GapRequest> gap_requests() const;
  std::uint64_t expected_sequence() const noexcept;
  std::uint64_t highest_sequence() const noexcept;
  std::uint64_t epoch() const noexcept;
  const MulticastStats& stats() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

class MulticastPublisher {
 public:
  explicit MulticastPublisher(MulticastPublisherConfig config);
  ~MulticastPublisher();

  MulticastPublisher(const MulticastPublisher&) = delete;
  MulticastPublisher& operator=(const MulticastPublisher&) = delete;

  bool publish(const MarketEvent& event) noexcept;
  std::uint64_t next_sequence() const noexcept;
  std::string last_error() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

class MulticastSubscriber {
 public:
  explicit MulticastSubscriber(MulticastSubscriberConfig config);
  ~MulticastSubscriber();

  MulticastSubscriber(const MulticastSubscriber&) = delete;
  MulticastSubscriber& operator=(const MulticastSubscriber&) = delete;

  // Receives at most max_datagrams without blocking, clears delivered, and
  // returns the number of ordered events appended to it.
  std::size_t poll(std::vector<SequencedEvent>& delivered, std::size_t max_datagrams = 64);
  std::uint16_t local_port() const noexcept;
  // 最近一个 datagram 的内核软件收包时间（CLOCK_REALTIME）；不可用时为 0。
  std::int64_t last_receive_time_ns() const noexcept;
  std::string last_error() const;
  std::vector<GapRequest> gap_requests() const;
  const MulticastStats& stats() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace md::distribution
