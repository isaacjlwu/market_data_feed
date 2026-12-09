#include "market/ingest/source_manager.h"

#include <utility>

namespace md::ingest {

SourceManager::SourceManager(std::unique_ptr<ISourceAdapter> primary,
                             std::unique_ptr<ISourceAdapter> backup,
                             SourceManagerConfig config)
    : primary_(std::move(primary)), backup_(std::move(backup)), config_(std::move(config)) {}

bool SourceManager::start() {
  if (!primary_ || !backup_) {
    last_error_ = "primary and backup adapters are required";
    return false;
  }
  AdapterConfig primary_config{"primary", config_.instruments};
  AdapterConfig backup_config{"backup", config_.instruments};
  if (!primary_->init(primary_config) || !backup_->init(backup_config) ||
      !primary_->start() || !backup_->start() ||
      !primary_->subscribe(config_.instruments) || !backup_->subscribe(config_.instruments) ||
      !primary_->connect() || !backup_->connect()) {
    last_error_ = !primary_->last_error().empty() ? primary_->last_error() : backup_->last_error();
    return false;
  }
  active_primary_ = true;
  failed_over_ = false;
  started_ = true;
  reconnect_attempts_ = 0;
  watermark_ = kUnavailableSequence;
  for (auto& slot : watermarks_) slot = {};
  last_primary_heartbeat_ms_ = 0;
  return true;
}

void SourceManager::stop() noexcept {
  if (primary_) primary_->stop();
  if (backup_) backup_->stop();
  started_ = false;
}

void SourceManager::on_heartbeat(bool primary, std::uint64_t now_ms) noexcept {
  if (primary) last_primary_heartbeat_ms_ = now_ms;
}

bool SourceManager::activate(bool primary) {
  auto& target = primary ? primary_ : backup_;
  if (!target || target->state() == SessionState::Error ||
      !target->subscribe(config_.instruments)) {
    last_error_ = target ? target->last_error() : "target adapter is unavailable";
    return false;
  }
  active_primary_ = primary;
  failed_over_ = !primary;
  return true;
}

bool SourceManager::manual_failover() {
  if (!started_) {
    last_error_ = "source manager is not started";
    return false;
  }
  return activate(!active_primary_);
}

bool SourceManager::reconnect_primary(std::uint64_t now_ms) {
  if (reconnect_attempts_ >= config_.max_reconnect_attempts || now_ms < next_reconnect_ms_) {
    return false;
  }
  ++reconnect_attempts_;
  primary_->stop();
  if (primary_->start() && primary_->subscribe(config_.instruments) && primary_->connect()) {
    last_primary_heartbeat_ms_ = now_ms;
    reconnect_attempts_ = 0;
    return true;
  }
  last_error_ = primary_->last_error();
  next_reconnect_ms_ = now_ms + config_.reconnect_backoff_ms;
  return false;
}

bool SourceManager::poll(std::uint64_t now_ms) {
  if (!started_) return false;
  if (active_primary_) {
    if (now_ms - last_primary_heartbeat_ms_ > config_.heartbeat_timeout_ms) {
      last_error_ = "primary heartbeat timeout";
      if (!activate(false)) return false;
      next_reconnect_ms_ = now_ms + config_.reconnect_backoff_ms;
    }
  } else {
    reconnect_primary(now_ms);
  }
  return true;
}

bool SourceManager::accept(const SourceEvent& input) {
  if (!started_ || input.from_primary != active_primary_) return false;
  if (input.source_sequence < 0) return true;
  const std::size_t start = input.event.channel_id % watermarks_.size();
  for (std::size_t offset = 0; offset < watermarks_.size(); ++offset) {
    auto& slot = watermarks_[(start + offset) % watermarks_.size()];
    if (slot.occupied && slot.channel_id == input.event.channel_id) {
      if (input.source_sequence <= slot.sequence) return false;
      slot.sequence = input.source_sequence;
      watermark_ = input.source_sequence;
      return true;
    }
    if (!slot.occupied) {
      slot.occupied = true;
      slot.channel_id = input.event.channel_id;
      slot.sequence = input.source_sequence;
      watermark_ = input.source_sequence;
      return true;
    }
  }
  last_error_ = "sequence watermark table is full";
  return false;
}

bool SourceManager::active_is_primary() const noexcept { return active_primary_; }
bool SourceManager::failed_over() const noexcept { return failed_over_; }
std::uint32_t SourceManager::reconnect_attempts() const noexcept { return reconnect_attempts_; }
std::int64_t SourceManager::watermark() const noexcept { return watermark_; }
const std::string& SourceManager::last_error() const noexcept { return last_error_; }

}  // namespace md::ingest
