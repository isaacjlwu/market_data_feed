#pragma once

#include <chrono>
#include <cstdint>

namespace md::distribution {

struct TscInfo {
  bool rdtscp_supported{false};
  bool invariant_tsc{false};
  bool usable{false};
};

struct TscCalibration {
  bool valid{false};
  std::uint64_t anchor_tsc{0};
  std::int64_t anchor_epoch_ns{0};
  double nanoseconds_per_tick{0.0};
};

TscInfo detect_tsc() noexcept;
std::uint64_t rdtscp() noexcept;
TscCalibration calibrate_tsc(
    std::chrono::nanoseconds sample = std::chrono::milliseconds{2}) noexcept;

class TimestampSource {
 public:
  TimestampSource() noexcept;
  explicit TimestampSource(const TscCalibration& calibration) noexcept;

  std::int64_t now_ns() const noexcept;
  bool using_tsc() const noexcept { return calibration_.valid; }
  const TscCalibration& calibration() const noexcept { return calibration_; }

 private:
  TscCalibration calibration_;
};

}  // namespace md::distribution
