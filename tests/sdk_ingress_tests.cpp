// Unit test for the SDK ingress-latency matcher (no BPF hardware required).
// Verifies ordinal + time-proximity matching and the percentile math that the
// eBPF-driven apps/sdk_ingress_latency.cpp uses to report published - ingress.

#include <market/bench/ingress_latency.h>

#include <cstdint>
#include <cstdio>
#include <iostream>
#include <stdexcept>
#include <vector>

namespace {

#define CHECK(expression) do { if (!(expression)) throw std::runtime_error(#expression); } while (false)

void test_ordinal_matching() {
  md::bench::IngressLatencyMatcher m(md::bench::IngressMatchMode::Ordinal);
  m.on_ingress(1000);   // seq 0
  m.on_ingress(2000);   // seq 1
  m.on_ingress(3000);   // seq 2
  const auto s0 = m.on_tick(1050);   // matches seq 0, latency 50
  const auto s1 = m.on_tick(2050);   // matches seq 1, latency 50
  const auto s2 = m.on_tick(3050);   // matches seq 2, latency 50
  const auto s3 = m.on_tick(4050);   // no ingress seq 3 -> unmatched
  CHECK(s0 == 0 && s1 == 1 && s2 == 2 && s3 == -1);
  const auto snap = m.snapshot();
  CHECK(snap.matched == 3 && snap.unmatched == 1);
  CHECK(snap.samples.size() == 3);
  CHECK(snap.min() == 50 && snap.max() == 50 && snap.percentile(0.5) == 50);
}

void test_time_proximity_matching() {
  md::bench::IngressLatencyMatcher m(md::bench::IngressMatchMode::TimeProximity,
                                     /*max_lookback_ns=*/1000000);
  m.on_ingress(1000);
  m.on_ingress(1500);
  m.on_ingress(2000);
  // Tick at 1700 -> latest ingress <= 1700 is seq 1 (1500), latency 200.
  const auto seq = m.on_tick(1700);
  CHECK(seq == 1);
  // Tick at 5000000 -> beyond lookback from all ingress -> unmatched.
  const auto far = m.on_tick(5000000);
  CHECK(far == -1);
  const auto snap = m.snapshot();
  CHECK(snap.matched == 1 && snap.unmatched == 1);
  CHECK(snap.percentile(0.5) == 200);
}

void test_percentiles() {
  md::bench::IngressLatencyMatcher m(md::bench::IngressMatchMode::Ordinal);
  // 100 ticks, ingress i*1000, published i*1000 + (i+1) -> latency = i+1.
  for (int i = 0; i < 100; ++i) m.on_ingress(static_cast<std::int64_t>(i) * 1000);
  for (int i = 0; i < 100; ++i)
    m.on_tick(static_cast<std::int64_t>(i) * 1000 + (i + 1));
  const auto snap = m.snapshot();
  CHECK(snap.matched == 100 && snap.unmatched == 0);
  CHECK(snap.min() == 1);
  CHECK(snap.max() == 100);
  CHECK(snap.percentile(0.5) == 51);   // index 50 (0-based) of {1..100}
  CHECK(snap.percentile(0.99) == 100);
  CHECK(snap.percentile(0.999) == 100);
}

}  // namespace

int main() {
  try {
    test_ordinal_matching();
    test_time_proximity_matching();
    test_percentiles();
    std::cout << "sdk_ingress_tests: PASS\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "sdk_ingress_tests: FAIL: " << error.what() << '\n';
    return 1;
  }
}
