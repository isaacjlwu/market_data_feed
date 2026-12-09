#include "market/distribution/timestamp.h"

#include <thread>

#if defined(__x86_64__) || defined(__i386__)
#include <cpuid.h>
#include <x86intrin.h>
#define MD_DISTRIBUTION_X86 1
#else
#define MD_DISTRIBUTION_X86 0
#endif

namespace md::distribution {

TscInfo detect_tsc() noexcept {
  TscInfo info;
#if MD_DISTRIBUTION_X86 && (defined(__GNUC__) || defined(__clang__))
  const unsigned int max_extended = __get_cpuid_max(0x80000000U, nullptr);
  if (max_extended >= 0x80000001U) {
    unsigned int eax = 0;
    unsigned int ebx = 0;
    unsigned int ecx = 0;
    unsigned int edx = 0;
    __cpuid_count(0x80000001U, 0, eax, ebx, ecx, edx);
    info.rdtscp_supported = (edx & (1U << 27)) != 0;
  }
  if (max_extended >= 0x80000007U) {
    unsigned int eax = 0;
    unsigned int ebx = 0;
    unsigned int ecx = 0;
    unsigned int edx = 0;
    __cpuid_count(0x80000007U, 0, eax, ebx, ecx, edx);
    info.invariant_tsc = (edx & (1U << 8)) != 0;
  }
#endif
  info.usable = info.rdtscp_supported && info.invariant_tsc;
  return info;
}

std::uint64_t rdtscp() noexcept {
#if MD_DISTRIBUTION_X86 && (defined(__GNUC__) || defined(__clang__))
  unsigned int auxiliary = 0;
  return __rdtscp(&auxiliary);
#else
  return 0;
#endif
}

TscCalibration calibrate_tsc(std::chrono::nanoseconds sample) noexcept {
  TscCalibration calibration;
  if (!detect_tsc().usable || sample <= std::chrono::nanoseconds::zero()) {
    return calibration;
  }

  const auto epoch_begin = std::chrono::system_clock::now();
  const std::uint64_t tsc_begin = rdtscp();
  std::this_thread::sleep_for(sample);
  const std::uint64_t tsc_end = rdtscp();
  const auto epoch_end = std::chrono::system_clock::now();
  const auto elapsed_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                              epoch_end - epoch_begin)
                              .count();
  if (elapsed_ns <= 0 || tsc_end <= tsc_begin) {
    return calibration;
  }
  const std::uint64_t elapsed_ticks = tsc_end - tsc_begin;

  calibration.valid = true;
  calibration.anchor_tsc = tsc_begin;
  calibration.anchor_epoch_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    epoch_begin.time_since_epoch())
                                    .count();
  calibration.nanoseconds_per_tick =
      static_cast<double>(elapsed_ns) / static_cast<double>(elapsed_ticks);
  return calibration;
}

namespace {

const TscCalibration& default_calibration() noexcept {
  static const TscCalibration calibration = calibrate_tsc();
  return calibration;
}

}  // namespace

TimestampSource::TimestampSource() noexcept
    : TimestampSource(default_calibration()) {}

TimestampSource::TimestampSource(const TscCalibration& calibration) noexcept
    : calibration_(calibration) {
  if (calibration_.nanoseconds_per_tick <= 0.0 || !detect_tsc().usable) {
    calibration_.valid = false;
  }
}

std::int64_t TimestampSource::now_ns() const noexcept {
  if (!calibration_.valid) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
  }

  const std::uint64_t current = rdtscp();
  if (current >= calibration_.anchor_tsc) {
    const auto elapsed = current - calibration_.anchor_tsc;
    return calibration_.anchor_epoch_ns +
           static_cast<std::int64_t>(static_cast<double>(elapsed) *
                                     calibration_.nanoseconds_per_tick);
  }
  const auto elapsed = calibration_.anchor_tsc - current;
  return calibration_.anchor_epoch_ns -
         static_cast<std::int64_t>(static_cast<double>(elapsed) *
                                   calibration_.nanoseconds_per_tick);
}

}  // namespace md::distribution
