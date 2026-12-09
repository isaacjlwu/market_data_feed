#include "market/distribution/external_channel.h"

#include <limits>
#include <stdexcept>
#include <utility>

namespace md::distribution {
namespace {

ExternalResult result(ExternalStatus status, std::string message) {
  return ExternalResult{status, std::move(message)};
}

}  // namespace

ConfiguredExternalChannelAdapter::ConfiguredExternalChannelAdapter(
    ExternalChannelKind kind, ExternalChannelConfig config,
    std::unique_ptr<ExternalTransport> transport)
    : kind_(kind),
      config_(std::move(config)),
      transport_(std::move(transport)),
      next_sequence_(config_.first_sequence) {
  if (config_.first_sequence == 0 ||
      config_.first_sequence == std::numeric_limits<std::uint64_t>::max()) {
    throw std::invalid_argument("external channel first sequence is outside the usable range");
  }
}

ConfiguredExternalChannelAdapter::~ConfiguredExternalChannelAdapter() { close(); }

ExternalChannelKind ConfiguredExternalChannelAdapter::kind() const noexcept { return kind_; }

ExternalResult ConfiguredExternalChannelAdapter::open() {
  if (open_) {
    return {};
  }
  const std::string_view name = external_channel_name(kind_);
  if (!config_.enabled) {
    return result(ExternalStatus::Blocked, std::string(name) + " adapter is disabled");
  }
  if (config_.endpoint.empty()) {
    return result(ExternalStatus::Unavailable,
                  std::string(name) + " endpoint is not configured");
  }
  if (!config_.in_memory && !config_.allow_external_io) {
    return result(ExternalStatus::Blocked,
                  std::string(name) + " external I/O is blocked by configuration");
  }
  if (transport_ == nullptr) {
    return result(ExternalStatus::Unavailable,
                  std::string(name) + " transport is not configured; no real client is bundled");
  }
  if (config_.topic.empty()) {
    return result(ExternalStatus::Invalid, std::string(name) + " topic is empty");
  }
  ExternalResult opened = transport_->open(kind_, config_);
  open_ = opened.ok();
  return opened;
}

ExternalResult ConfiguredExternalChannelAdapter::publish(const MarketEvent& event) {
  if (!open_ || transport_ == nullptr) {
    return result(ExternalStatus::Unavailable, "external channel is not open");
  }
  if (next_sequence_ == 0 || next_sequence_ == std::numeric_limits<std::uint64_t>::max()) {
    return result(ExternalStatus::Invalid, "external channel sequence is exhausted");
  }
  ExternalResult published = transport_->publish(config_.topic, next_sequence_, event);
  if (published.ok()) {
    ++next_sequence_;
  }
  return published;
}

ExternalResult ConfiguredExternalChannelAdapter::receive(ExternalDelivery& delivery) {
  if (!open_ || transport_ == nullptr) {
    return result(ExternalStatus::Unavailable, "external channel is not open");
  }
  return transport_->receive(config_.topic, delivery);
}

void ConfiguredExternalChannelAdapter::close() noexcept {
  if (open_ && transport_ != nullptr) {
    transport_->close();
  }
  open_ = false;
}

bool ConfiguredExternalChannelAdapter::is_open() const noexcept { return open_; }
std::uint64_t ConfiguredExternalChannelAdapter::next_sequence() const noexcept {
  return next_sequence_;
}

std::unique_ptr<ExternalChannelAdapter> make_external_channel_adapter(
    ExternalChannelKind kind, ExternalChannelConfig config,
    std::unique_ptr<ExternalTransport> transport) {
  return std::make_unique<ConfiguredExternalChannelAdapter>(kind, std::move(config),
                                                             std::move(transport));
}

std::string_view external_channel_name(ExternalChannelKind kind) noexcept {
  switch (kind) {
    case ExternalChannelKind::WebSocket:
      return "WebSocket";
    case ExternalChannelKind::Kafka:
      return "Kafka";
    case ExternalChannelKind::RabbitMq:
      return "RabbitMQ";
  }
  return "UnknownExternalChannel";
}

}  // namespace md::distribution
