#pragma once

#include "market/event.h"

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace md::distribution {

enum class ExternalChannelKind : std::uint8_t {
  WebSocket = 1,
  Kafka = 2,
  RabbitMq = 3,
};

enum class ExternalStatus : std::uint8_t {
  Ok = 0,
  Empty = 1,
  Unavailable = 2,
  Blocked = 3,
  Backpressure = 4,
  Invalid = 5,
  IoError = 6,
};

struct ExternalResult {
  ExternalStatus status{ExternalStatus::Ok};
  std::string message;
  bool ok() const noexcept { return status == ExternalStatus::Ok; }
};

struct ExternalChannelConfig {
  std::string endpoint;
  std::string topic;
  std::uint64_t first_sequence{1};
  bool enabled{true};
  bool in_memory{false};
  bool allow_external_io{false};
};

struct ExternalDelivery {
  std::uint64_t sequence{0};
  MarketEvent event{};
};

// Implemented by a real client library or an in-memory/mock transport. This
// repository intentionally supplies no pretend WebSocket/Kafka/RabbitMQ client.
class ExternalTransport {
 public:
  virtual ~ExternalTransport() = default;
  virtual ExternalResult open(ExternalChannelKind kind,
                              const ExternalChannelConfig& config) = 0;
  virtual ExternalResult publish(std::string_view topic, std::uint64_t sequence,
                                 const MarketEvent& event) = 0;
  virtual ExternalResult receive(std::string_view topic, ExternalDelivery& delivery) = 0;
  virtual void close() noexcept = 0;
};

class ExternalChannelAdapter {
 public:
  virtual ~ExternalChannelAdapter() = default;
  virtual ExternalChannelKind kind() const noexcept = 0;
  virtual ExternalResult open() = 0;
  virtual ExternalResult publish(const MarketEvent& event) = 0;
  virtual ExternalResult receive(ExternalDelivery& delivery) = 0;
  virtual void close() noexcept = 0;
  virtual bool is_open() const noexcept = 0;
  virtual std::uint64_t next_sequence() const noexcept = 0;
};

class ConfiguredExternalChannelAdapter final : public ExternalChannelAdapter {
 public:
  ConfiguredExternalChannelAdapter(ExternalChannelKind kind, ExternalChannelConfig config,
                                   std::unique_ptr<ExternalTransport> transport);
  ~ConfiguredExternalChannelAdapter() override;

  ExternalChannelKind kind() const noexcept override;
  ExternalResult open() override;
  ExternalResult publish(const MarketEvent& event) override;
  ExternalResult receive(ExternalDelivery& delivery) override;
  void close() noexcept override;
  bool is_open() const noexcept override;
  std::uint64_t next_sequence() const noexcept override;

 private:
  ExternalChannelKind kind_;
  ExternalChannelConfig config_;
  std::unique_ptr<ExternalTransport> transport_;
  bool open_{false};
  std::uint64_t next_sequence_{1};
};

std::unique_ptr<ExternalChannelAdapter> make_external_channel_adapter(
    ExternalChannelKind kind, ExternalChannelConfig config,
    std::unique_ptr<ExternalTransport> transport = {});
std::string_view external_channel_name(ExternalChannelKind kind) noexcept;

}  // namespace md::distribution
