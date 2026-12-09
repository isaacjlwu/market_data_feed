#pragma once

#include "market/ingest/adapter.h"

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace md::ingest {

struct SourceManagerConfig {
  std::uint64_t heartbeat_timeout_ms{3000};
  std::uint64_t reconnect_backoff_ms{100};
  std::uint32_t max_reconnect_attempts{5};
  std::vector<std::uint32_t> instruments;
};

struct SourceEvent {
  bool from_primary{true};
  std::uint16_t source_id{0};
  std::int64_t source_sequence{kUnavailableSequence};
  MarketEvent event{};
};

class SourceManager {
 public:
  SourceManager(std::unique_ptr<ISourceAdapter> primary,
                std::unique_ptr<ISourceAdapter> backup,
                SourceManagerConfig config = {});

  bool start();
  void stop() noexcept;
  void on_heartbeat(bool primary, std::uint64_t now_ms) noexcept;
  bool poll(std::uint64_t now_ms);
  bool manual_failover();
  bool accept(const SourceEvent& input);
  bool active_is_primary() const noexcept;
  bool failed_over() const noexcept;
  std::uint32_t reconnect_attempts() const noexcept;
  std::int64_t watermark() const noexcept;
  const std::string& last_error() const noexcept;

 private:
  bool activate(bool primary);
  bool reconnect_primary(std::uint64_t now_ms);

  std::unique_ptr<ISourceAdapter> primary_;
  std::unique_ptr<ISourceAdapter> backup_;
  SourceManagerConfig config_;
  bool active_primary_{true};
  bool failed_over_{false};
  bool started_{false};
  std::uint64_t last_primary_heartbeat_ms_{0};
  std::uint64_t next_reconnect_ms_{0};
  std::uint32_t reconnect_attempts_{0};
  struct StreamWatermark {
    bool occupied{false};
    std::uint32_t channel_id{0};
    std::int64_t sequence{kUnavailableSequence};
  };
  std::array<StreamWatermark, 1024> watermarks_{};
  std::int64_t watermark_{kUnavailableSequence};
  std::string last_error_;
};

}  // namespace md::ingest
