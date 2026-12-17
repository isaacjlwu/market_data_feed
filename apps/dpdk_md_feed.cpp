// DPDK market-data receiver: MoldUDP64/ITCH over UDP -> NormalizedTick -> SHM.
//
// Wire-arrival timestamp source: NIC hardware RX timestamp read through the
// DPDK timesync API (per-mbuf `m->timestamp` when PKT_RX_TIMESTAMP is set,
// driven by DEV_RX_OFFLOAD_TIMESTAMP + rte_eth_timesync_enable; the legacy
// rte_eth_timesync_read_rx_timestamp is kept as a fallback). The NIC PTP clock
// is calibrated against CLOCK_MONOTONIC at startup (median offset over N
// samples), so wire_arrival_mono_ns is directly comparable with the eBPF
// `bpf_ktime_get_ns()` start used by the SDK path and with published_mono_ns.
//
// This file is gated behind -DMD_BUILD_DPDK=ON and requires `pkg-config
// --exists libdpdk`. It cannot be compiled on the current dev machine (no
// libdpdk); the decode/projection core it uses (md::dpdk::MoldudpItchDecoder
// + to_normalized) is exercised without DPDK by tests/dpdk_decode_tests.cpp.
//
// Usage:
//   sudo ./dpdk_md_feed -- -l 2 --socket-mem 512 --file-prefix mdfeed \
//       --port-id 0 --queue-id 0 --udp-port 6000 --stats-interval-sec 5
//   --sw-timestamp 1: NIC has no PTP clock (virtio, net_pcap, ...), stamp the
//       packet in software right after rte_eth_rx_burst() so latency samples
//       still get produced. Those samples cover poll->publish only and are not
//       comparable with hardware-timestamp numbers.
// (Everything before the first `--` is passed to rte_eal_init.)

#include <market/dpdk/dpdk_md_pipeline.h>
#include <market/dpdk/moldudp_codec.h>
#include <market/live/protocol.h>
#include <market/live/shm_spsc.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

// rte_version.h MUST come first: it defines RTE_VERSION / RTE_VERSION_NUM /
// RTE_MBUF_DYNFIELD_TIMESTAMP_NAME, which every #if below depends on.
#include <rte_version.h>

// Safety net: RTE_VERSION_NUM may be missing on distro-patched DPDK headers.
#ifndef RTE_VERSION_NUM
#define RTE_VERSION_NUM(a, b, c, d) ((a) << 24 | (b) << 16 | (c) << 8 | (d))
#endif

// ---------------------------------------------------------------------------
// DPDK version / feature detection
//
// Prefer compile-time feature macros over the numeric RTE_VERSION: a distro
// backport can deliver a 22.11 / 23.11 header API while leaving RTE_VERSION
// frozen at an older value, which would otherwise misroute the #if branches.
// ---------------------------------------------------------------------------

// Feature: per-packet RX timestamp delivered via dynamic mbuf field (>= 22.11)
#if defined(RTE_MBUF_DYNFIELD_TIMESTAMP_NAME) || __has_include(<rte_mbuf_dyn.h>)
#include <rte_mbuf_dyn.h>
#ifndef RTE_MBUF_DYNFIELD_TIMESTAMP_NAME
// Header exists on disk but the symbol isn't exposed in older dyn.h variants;
// fall back to the version number below.
#define DPDK_HAS_DYNFIELD_TIMESTAMP 0
#else
#define DPDK_HAS_DYNFIELD_TIMESTAMP 1
#endif
#else
#define DPDK_HAS_DYNFIELD_TIMESTAMP 0
#endif

// ---------------------------------------------------------------------------
// rte_eth_timesync_{enable,read_rx_timestamp} signature detection.
//
// The signature changed twice across DPDK history:
//   <  20.08   : single-param enable, 3-param read_rx (no queue_id)
//   20.08-22.10: two-param  enable, 4-param read_rx (queue_id added)
//   >= 22.11   : single-param enable, 3-param read_rx (queue_id removed again)
//
// Debian/Ubuntu distro backports the 22.11 API signatures (including the
// PKT_RX_TIMESTAMP removal) onto RTE_VERSION = 0x150b0xxx (21.11), which
// leaves the old version-number comparison mis-routed. To handle that hybrid
// state we rely on PKT_RX_TIMESTAMP as a companion sentinel: it was removed
// *exactly* in 22.11, the same release that dropped the queue_id parameter.
// So PKT_RX_TIMESTAMP's presence tells us whether the 20.08-22.10 queue-id
// overload is actually available on this build.
// ---------------------------------------------------------------------------
#if DPDK_HAS_DYNFIELD_TIMESTAMP
// Pure 22.11+ path: dynfield timestamps exist, timesync has no queue arg.
#define DPDK_TIMESYNC_HAS_QUEUE_ARG 0
#elif defined(PKT_RX_TIMESTAMP)
// Classic pre-22.11 world: PKT_RX_TIMESTAMP macro still present → queue arg.
#define DPDK_TIMESYNC_HAS_QUEUE_ARG 1
#else
// Neither dynfield timestamps nor PKT_RX_TIMESTAMP present: this is a
// distro-backport hybrid (RTE_VERSION frozen at e.g. 21.11 but API already
// 22.11-style). Fall back to the queue_id-less overload.
#define DPDK_TIMESYNC_HAS_QUEUE_ARG 0
#endif

#include <rte_cycles.h>
#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_lcore.h>
#include <rte_mbuf.h>
#include <rte_malloc.h>

// Constant renamed in DPDK 22.11; keep the older name working.
#if !defined(RTE_ETH_RX_OFFLOAD_TIMESTAMP) && defined(DEV_RX_OFFLOAD_TIMESTAMP)
#define RTE_ETH_RX_OFFLOAD_TIMESTAMP DEV_RX_OFFLOAD_TIMESTAMP
#endif

namespace {

std::atomic<int> g_stop{0};
void handle_stop(int) { g_stop.store(1); }

struct AppConfig {
  std::uint16_t port_id{0};
  std::uint16_t queue_id{0};
  std::uint16_t nb_rxd{1024};
  std::uint16_t udp_port{6000};
  std::size_t queue_capacity{live::kTickCapacity};
  std::string queue_name{live::kTickQueue};
  int stats_interval_sec{5};
  int recalibrate_sec{30};
  // Without a downstream consumer the SHM ring fills up. In that case a single
  // push attempt + drop keeps receiving (and keeps the decode/latency loop
  // running) instead of spinning, exactly like MD_PUBLISH_DROP in openctp_md.
  bool drop_when_full{false};
  // NICs without a PTP clock (virtio, net_pcap, ...) never deliver a hardware
  // RX timestamp. With this on, the packet is stamped in software right after
  // the burst comes back, so latency samples exist; the measurement then starts
  // at poll time, not on the wire.
  bool sw_timestamp{false};
  // Diagnostic: time decode / projection / SHM push separately. Adds two
  // clock reads per tick, so it inflates the measured latency slightly.
  bool stage_timing{false};
};

// Per-packet NIC RX timestamp plumbing.
//
// DPDK >= 22.11 delivers the hardware timestamp in the dynamic mbuf field
// `rte_dynfield_timestamp`, flagged by `rte_dynflag_rx_timestamp`; older
// releases exposed it as `m->timestamp` + `PKT_RX_TIMESTAMP`. Both paths are
// handled via DPDK_HAS_DYNFIELD_TIMESTAMP (feature detection above).
#if DPDK_HAS_DYNFIELD_TIMESTAMP
int g_ts_field_offset = -1;
int g_ts_flag_bit = -1;

// Must be called before rte_eth_dev_configure(): the PMD reuses these
// registrations when RTE_ETH_RX_OFFLOAD_TIMESTAMP is enabled.
bool register_rx_timestamp_hooks() {
  struct rte_mbuf_dynfield field = {};
  std::snprintf(field.name, sizeof(field.name), "%s", RTE_MBUF_DYNFIELD_TIMESTAMP_NAME);
  field.size = sizeof(std::uint64_t);
  field.align = alignof(std::uint64_t);
  struct rte_mbuf_dynflag flag = {};
  std::snprintf(flag.name, sizeof(flag.name), "%s", RTE_MBUF_DYNFLAG_RX_TIMESTAMP_NAME);
  g_ts_field_offset = rte_mbuf_dynfield_register(&field);
  g_ts_flag_bit = rte_mbuf_dynflag_register(&flag);
  return g_ts_field_offset >= 0 && g_ts_flag_bit >= 0;
}
#endif

int timesync_enable(std::uint16_t port, std::uint16_t queue_id) {
#if DPDK_TIMESYNC_HAS_QUEUE_ARG
  return rte_eth_timesync_enable(port, queue_id);
#else
  (void)queue_id;
  return rte_eth_timesync_enable(port);
#endif
}

int timesync_read_rx(std::uint16_t port, std::uint16_t queue_id, struct timespec* ts) {
  std::uint32_t ts_flags = 0;
#if DPDK_TIMESYNC_HAS_QUEUE_ARG
  return rte_eth_timesync_read_rx_timestamp(port, queue_id, ts, ts_flags);
#else
  (void)queue_id;
  return rte_eth_timesync_read_rx_timestamp(port, ts, ts_flags);
#endif
}

std::string flag_value(int argc, char** argv, const char* key,
                       const std::string& def = {}) {
  const std::string eq = std::string("--") + key + "=";
  const std::string bare = std::string("--") + key;
  for (int i = 1; i < argc; ++i) {
    std::string_view a = argv[i];
    if (a.rfind(eq, 0) == 0) return std::string(a.substr(eq.size()));
    if (a == bare && i + 1 < argc) return argv[i + 1];
  }
  return def;
}

std::uint64_t mono_now_ns() {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

std::uint64_t timespec_to_ns(const struct timespec& ts) {
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

std::int64_t median(std::vector<std::int64_t> v) {
  if (v.empty()) return 0;
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

// Calibrate offset so that  wire_arrival_mono = wire_nic_ns + offset.
std::int64_t calibrate_clock_offset(std::uint16_t port, int samples) {
  std::vector<std::int64_t> offsets;
  offsets.reserve(samples);
  for (int i = 0; i < samples; ++i) {
    struct timespec nic;
    if (rte_eth_timesync_read_time(port, &nic) != 0) {
      rte_delay_us(1000);
      continue;
    }
    // Read mono immediately after the NIC read to minimize skew.
    const std::uint64_t mono = mono_now_ns();
    offsets.push_back(static_cast<std::int64_t>(mono) -
                      static_cast<std::int64_t>(timespec_to_ns(nic)));
    rte_delay_us(2000);
  }
  return median(std::move(offsets));
}

struct LatencyWindow {
  std::vector<std::int64_t> samples;
  std::uint64_t ticks_published{0};
  std::uint64_t rx_packets{0};
  std::uint64_t decode_errors{0};
  std::uint64_t no_hw_ts{0};
  std::uint64_t dropped_full{0};
  // Port-level counters from rte_eth_stats_get(): packets the NIC/PMD dropped
  // before rte_eth_rx_burst() could return them. Non-zero here means the
  // receiver is overloaded and the latency samples cover only a subset of the
  // replay, so the numbers must not be used as an ingest-latency result.
  std::uint64_t hw_missed{0};
  std::uint64_t hw_errors{0};
  // Per-window MoldUDP64 continuity. gaps/missing > 0 means the stream skipped
  // forward (packets lost before the decoder); restarts is a looped replay.
  std::uint64_t seq_gaps{0};
  std::uint64_t seq_missing{0};
  std::uint64_t seq_restarts{0};
  // Per-stage samples, only filled with --stage-timing. decode_ is per packet,
  // project_/push_ are per tick; the extra clock reads inflate them slightly.
  std::vector<std::int64_t> decode_ns;
  std::vector<std::int64_t> moldudp_ns;
  std::vector<std::int64_t> feed_ns;
  std::vector<std::int64_t> project_ns;
  std::vector<std::int64_t> push_ns;

  void add(std::int64_t latency_ns) { samples.push_back(latency_ns); }

  static void print_stage(const std::string& tag, const char* name,
                          std::vector<std::int64_t> values) {
    if (values.empty()) return;
    std::sort(values.begin(), values.end());
    auto pct = [&](double p) {
      const std::size_t idx = std::min<std::size_t>(
          values.size() - 1, static_cast<std::size_t>(p * static_cast<double>(values.size())));
      return values[idx];
    };
    std::printf("[%s] stage_ns %-8s count=%llu p50=%lld p99=%lld p999=%lld\n", tag.c_str(),
                name, static_cast<unsigned long long>(values.size()),
                static_cast<long long>(pct(0.50)), static_cast<long long>(pct(0.99)),
                static_cast<long long>(pct(0.999)));
  }

  void report(const std::string& tag) const {
    if (samples.empty()) {
      std::printf("[%s] packets=%llu ticks=%llu decode_errors=%llu no_hw_ts=%llu "
                  "dropped_full=%llu imissed=%llu ierrors=%llu "
                  "seq_gaps=%llu seq_missing=%llu seq_restarts=%llu samples=0\n",
                  tag.c_str(), static_cast<unsigned long long>(rx_packets),
                  static_cast<unsigned long long>(ticks_published),
                  static_cast<unsigned long long>(decode_errors),
                  static_cast<unsigned long long>(no_hw_ts),
                  static_cast<unsigned long long>(dropped_full),
                  static_cast<unsigned long long>(hw_missed),
                  static_cast<unsigned long long>(hw_errors),
                  static_cast<unsigned long long>(seq_gaps),
                  static_cast<unsigned long long>(seq_missing),
                  static_cast<unsigned long long>(seq_restarts));
      return;
    }
    std::vector<std::int64_t> s = samples;
    std::sort(s.begin(), s.end());
    auto pct = [&](double p) {
      const std::size_t idx = std::min<std::size_t>(
          s.size() - 1, static_cast<std::size_t>(p * static_cast<double>(s.size())));
      return s[idx];
    };
    std::printf(
        "[%s] packets=%llu ticks=%llu decode_errors=%llu no_hw_ts=%llu "
        "dropped_full=%llu imissed=%llu ierrors=%llu "
        "seq_gaps=%llu seq_missing=%llu seq_restarts=%llu "
        "latency_ns count=%llu min=%lld p50=%lld p99=%lld p999=%lld max=%lld\n",
        tag.c_str(), static_cast<unsigned long long>(rx_packets),
        static_cast<unsigned long long>(ticks_published),
        static_cast<unsigned long long>(decode_errors),
        static_cast<unsigned long long>(no_hw_ts),
        static_cast<unsigned long long>(dropped_full),
        static_cast<unsigned long long>(hw_missed),
        static_cast<unsigned long long>(hw_errors),
        static_cast<unsigned long long>(seq_gaps),
        static_cast<unsigned long long>(seq_missing),
        static_cast<unsigned long long>(seq_restarts),
        static_cast<unsigned long long>(s.size()), static_cast<long long>(s.front()),
        static_cast<long long>(pct(0.50)), static_cast<long long>(pct(0.99)),
        static_cast<long long>(pct(0.999)), static_cast<long long>(s.back()));
    if (!decode_ns.empty()) {
      print_stage(tag, "decode", decode_ns);
      print_stage(tag, "moldudp", moldudp_ns);
      print_stage(tag, "itch", feed_ns);
      print_stage(tag, "project", project_ns);
      print_stage(tag, "push", push_ns);
    }
  }
};

// Projects each decoded ITCH message straight into the SHM ring. The decoder
// callback carries it, so the 1 KiB MarketEvent no longer round-trips through
// an intermediate std::vector per datagram. Per-packet fields are refreshed by
// begin_packet() before every decode().
struct TickSink {
  live::ShmWriter<live::NormalizedTick>* queue{nullptr};
  LatencyWindow* win{nullptr};
  std::uint64_t tick_counter{0};
  std::int64_t callback_mono_ns{0};
  std::int64_t wire_mono_ns{0};
  live::ArrivalMode arrival{live::ArrivalMode::None};
  bool count_latency{false};
  bool drop_when_full{false};
  bool stage_timing{false};
  // Per-datagram sums, used to separate ITCH parsing from project+push in the
  // stage report (both now happen inside decode()).
  std::int64_t packet_project_ns{0};
  std::int64_t packet_push_ns{0};

  void begin_packet(std::int64_t callback_mono, std::int64_t wire_mono,
                    live::ArrivalMode mode, bool count) noexcept {
    callback_mono_ns = callback_mono;
    wire_mono_ns = wire_mono;
    arrival = mode;
    count_latency = count;
    packet_project_ns = 0;
    packet_push_ns = 0;
  }

  void operator()(const md::MarketEvent& e) {
    const std::uint64_t project_start = stage_timing ? mono_now_ns() : 0;
    auto tick = md::dpdk::to_normalized(e, tick_counter, 0, callback_mono_ns,
                                        wire_mono_ns, arrival);
    if (stage_timing) {
      const std::int64_t project_ns =
          static_cast<std::int64_t>(mono_now_ns() - project_start);
      win->project_ns.push_back(project_ns);
      packet_project_ns += project_ns;
    }
    constexpr std::size_t kMaxAttempts = 10000;
    for (std::size_t attempt = 0; attempt < kMaxAttempts; ++attempt) {
      tick.published_mono_ns = static_cast<std::int64_t>(mono_now_ns());
      if (queue->try_push(tick)) {
        if (stage_timing) {
          const std::int64_t push_ns =
              static_cast<std::int64_t>(mono_now_ns()) - tick.published_mono_ns;
          win->push_ns.push_back(push_ns);
          packet_push_ns += push_ns;
        }
        ++win->ticks_published;
        if (count_latency) win->add(tick.published_mono_ns - tick.wire_arrival_mono_ns);
        break;
      }
      if (drop_when_full) {
        ++win->dropped_full;
        break;
      }
      if (attempt + 1 != kMaxAttempts) std::this_thread::yield();
    }
    ++tick_counter;
  }
};

void configure_port(std::uint16_t port, std::uint16_t queue_id, std::uint16_t nb_rxd,
                    struct rte_mempool* pool) {
  struct rte_eth_dev_info info;
  if (rte_eth_dev_info_get(port, &info) != 0)
    throw std::runtime_error("rte_eth_dev_info_get failed");

  struct rte_eth_conf port_conf = {};
  if (rte_eth_dev_configure(port, 1, 0, &port_conf) != 0)
    throw std::runtime_error("rte_eth_dev_configure failed");

  struct rte_eth_rxconf rx_conf = info.default_rxconf;
  if ((info.rx_offload_capa & RTE_ETH_RX_OFFLOAD_TIMESTAMP) != 0) {
    rx_conf.offloads |= RTE_ETH_RX_OFFLOAD_TIMESTAMP;
  }
  if (rte_eth_rx_queue_setup(port, queue_id, nb_rxd, SOCKET_ID_ANY, &rx_conf, pool) != 0)
    throw std::runtime_error("rte_eth_rx_queue_setup failed");
  if (rte_eth_dev_start(port) != 0) throw std::runtime_error("rte_eth_dev_start failed");
  rte_eth_promiscuous_enable(port);

  const int ts = timesync_enable(port, queue_id);
  std::fprintf(stderr,
               "[dpdk_md] port=%u queue=%u timesync_enable=%s rx_offload_timestamp=%s\n",
               port, queue_id, ts == 0 ? "ok" : "unsupported",
               (info.rx_offload_capa & RTE_ETH_RX_OFFLOAD_TIMESTAMP) ? "yes" : "no");
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, handle_stop);
  std::signal(SIGTERM, handle_stop);

  // Split argv into EAL args (everything up to the first `--`) and app args.
  int eal_argc = argc;
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--") == 0) {
      eal_argc = i;
      break;
    }
  }
  const int eal_ret = rte_eal_init(eal_argc, argv);
  if (eal_ret < 0) {
    std::fprintf(stderr, "[dpdk_md] rte_eal_init failed\n");
    return 1;
  }
  int app_argc = argc - eal_ret;
  char** app_argv = argv + eal_ret;
  // Skip a leading "--" separator if present after EAL's consumed args.
  if (app_argc > 0 && std::strcmp(app_argv[0], "--") == 0) {
    ++app_argv;
    --app_argc;
  }

  AppConfig cfg;
  cfg.port_id = static_cast<std::uint16_t>(std::stoul(flag_value(app_argc, app_argv, "port-id", "0")));
  cfg.queue_id = static_cast<std::uint16_t>(std::stoul(flag_value(app_argc, app_argv, "queue-id", "0")));
  cfg.nb_rxd = static_cast<std::uint16_t>(std::stoul(flag_value(app_argc, app_argv, "nb-rxd", "1024")));
  cfg.udp_port = static_cast<std::uint16_t>(std::stoul(flag_value(app_argc, app_argv, "udp-port", "6000")));
  cfg.queue_capacity = static_cast<std::size_t>(std::stoull(
      flag_value(app_argc, app_argv, "capacity", std::to_string(live::kTickCapacity))));
  cfg.queue_name = flag_value(app_argc, app_argv, "queue", live::kTickQueue);
  cfg.stats_interval_sec = std::stoi(flag_value(app_argc, app_argv, "stats-interval-sec", "5"));
  cfg.recalibrate_sec = std::stoi(flag_value(app_argc, app_argv, "recalibrate-sec", "30"));
  cfg.drop_when_full = !flag_value(app_argc, app_argv, "drop-when-full", "0").empty() &&
                       flag_value(app_argc, app_argv, "drop-when-full", "0") != "0";
  cfg.sw_timestamp = !flag_value(app_argc, app_argv, "sw-timestamp", "0").empty() &&
                     flag_value(app_argc, app_argv, "sw-timestamp", "0") != "0";
  cfg.stage_timing = !flag_value(app_argc, app_argv, "stage-timing", "0").empty() &&
                     flag_value(app_argc, app_argv, "stage-timing", "0") != "0";

  if (rte_eth_dev_count_avail() == 0)
    throw std::runtime_error("no DPDK ports available");
  if (!rte_eth_dev_is_valid_port(cfg.port_id))
    throw std::runtime_error("invalid port_id");

  struct rte_mempool* pool = rte_pktmbuf_pool_create(
      "md_feed_mbufs", 8191, 250, 0, RTE_MBUF_DEFAULT_BUF_SIZE, SOCKET_ID_ANY);
  if (pool == nullptr) throw std::runtime_error("mempool create failed");

#if DPDK_HAS_DYNFIELD_TIMESTAMP
  // Must precede rte_eth_dev_configure(): the PMD reuses this registration
  // when RTE_ETH_RX_OFFLOAD_TIMESTAMP is enabled.
  if (!register_rx_timestamp_hooks()) {
    std::fprintf(stderr,
                 "[dpdk_md] warning: RX timestamp dynfield registration failed; "
                 "falling back to timesync_read_rx_timestamp\n");
  }
#endif

  configure_port(cfg.port_id, cfg.queue_id, cfg.nb_rxd, pool);

  if (::shm_unlink(cfg.queue_name.c_str()) != 0 && errno != ENOENT)
    throw std::runtime_error("shm_unlink " + cfg.queue_name + ": " + std::strerror(errno));
  live::ShmWriter<live::NormalizedTick> queue(cfg.queue_name, cfg.queue_capacity);
  // Page-fault the whole ring once before receiving, so the first pass does not
  // carry one minor fault per 4 KiB page in its push latency.
  const auto warm_start = std::chrono::steady_clock::now();
  queue.warm();
  const auto warm_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::now() - warm_start).count();
  std::fprintf(stderr, "[dpdk_md] shm warm: capacity=%zu touched in %lld ms\n",
               cfg.queue_capacity, static_cast<long long>(warm_ms));

  std::int64_t clock_offset = calibrate_clock_offset(cfg.port_id, 31);
  std::fprintf(stderr, "[dpdk_md] clock offset (mono - nic) median=%lld ns\n",
               static_cast<long long>(clock_offset));

  md::dpdk::MoldudpItchDecoder decoder;
  LatencyWindow win;
  auto last_calib = std::chrono::steady_clock::now();
  auto last_stats = std::chrono::steady_clock::now();

  TickSink sink;
  sink.queue = &queue;
  sink.win = &win;
  sink.drop_when_full = cfg.drop_when_full;
  sink.stage_timing = cfg.stage_timing;
  decoder = md::dpdk::MoldudpItchDecoder([&sink](const md::MarketEvent& e) { sink(e); });
  decoder.set_timing(cfg.stage_timing);
  std::fprintf(stderr,
               "[dpdk_md] running: port=%u queue=%u udp_port=%u queue=%s capacity=%zu\n",
               cfg.port_id, cfg.queue_id, cfg.udp_port, cfg.queue_name.c_str(),
               cfg.queue_capacity);
  if (cfg.sw_timestamp)
    std::fprintf(stderr,
                 "[dpdk_md] sw_timestamp=on (origin=poll, no wire time; "
                 "not comparable with hardware-timestamp runs)\n");
  if (cfg.stage_timing)
    std::fprintf(stderr,
                 "[dpdk_md] stage_timing=on (decode/project/push split; "
                 "adds 2 clock reads per tick, slight inflation)\n");

  md::dpdk::MoldudpSeqStats last_seq{};

  while (g_stop.load() == 0) {
    struct rte_mbuf* bufs[32];
    const std::uint16_t n = rte_eth_rx_burst(cfg.port_id, cfg.queue_id, bufs, 32);
    for (std::uint16_t i = 0; i < n; ++i) {
      struct rte_mbuf* m = bufs[i];
      ++win.rx_packets;
      const std::uint8_t* data = rte_pktmbuf_mtod(m, const std::uint8_t*);
      const std::uint16_t len = rte_pktmbuf_data_len(m);

      std::uint64_t wire_nic_ns = 0;
      bool have_hw_ts = false;
#if DPDK_HAS_DYNFIELD_TIMESTAMP
      // Pure 22.11+: per-packet timestamp in the dynamic mbuf field.
      if (g_ts_field_offset >= 0 && g_ts_flag_bit >= 0 &&
          (m->ol_flags & (1ULL << g_ts_flag_bit)) != 0) {
        wire_nic_ns = *RTE_MBUF_DYNFIELD(m, g_ts_field_offset, std::uint64_t*);
        have_hw_ts = true;
      }
#elif defined(PKT_RX_TIMESTAMP)
      // Classic pre-22.11: PKT_RX_TIMESTAMP flag + m->timestamp member.
      if ((m->ol_flags & PKT_RX_TIMESTAMP) != 0) {
        wire_nic_ns = m->timestamp;  // NIC PTP clock domain
        have_hw_ts = true;
      }
#else
      // Distro-backport hybrid (RTE_VERSION < 22.11 but API already is):
      // neither dynfield timestamps nor PKT_RX_TIMESTAMP exist. Per-packet
      // mbuf timestamp is simply unavailable on this build; skip straight to
      // the port-level timesync_read_rx_timestamp fallback below.
#endif
      if (!have_hw_ts) {
        // Per-packet timestamp unavailable: fall back to the port's "latest RX
        // timestamp" register (coarser, and shared by the whole burst).
        struct timespec rx_ts;
        if (timesync_read_rx(cfg.port_id, cfg.queue_id, &rx_ts) == 0) {
          wire_nic_ns = timespec_to_ns(rx_ts);
          have_hw_ts = true;
        }
      }
      // A zero NIC timestamp means "the driver did not stamp this packet"
      // (software vdevs such as net_pcap, or a NIC without PTP). Treating it as
      // valid would fabricate a multi-hour latency, so reject it explicitly.
      if (have_hw_ts && wire_nic_ns == 0) have_hw_ts = false;
      // Software fallback: no NIC timestamp at all (virtio / net_pcap / NIC
      // without PTP). Stamp the burst in userspace so latency samples exist.
      // The origin is poll time, so this excludes wire transit and adds up to
      // one burst interval of skew.
      bool have_sw_ts = false;
      if (!have_hw_ts && cfg.sw_timestamp) {
        wire_nic_ns = mono_now_ns();  // already CLOCK_MONOTONIC: no offset needed
        have_sw_ts = true;
      }
      if (!have_hw_ts && !have_sw_ts) ++win.no_hw_ts;

      const std::int64_t wire_mono_ns =
          have_hw_ts ? static_cast<std::int64_t>(wire_nic_ns) + clock_offset
                     : (have_sw_ts ? static_cast<std::int64_t>(wire_nic_ns) : 0);
      const std::int64_t callback_mono = static_cast<std::int64_t>(mono_now_ns());

      const std::span<const std::uint8_t> frame(data, len);
      const auto udp = md::moldudp::strip_l2_l3_l4(frame);
      if (udp && md::moldudp::udp_dst_port(frame) == cfg.udp_port) {
        sink.begin_packet(
            callback_mono, wire_mono_ns,
            have_hw_ts ? live::ArrivalMode::DpdkHardware
                       : (have_sw_ts ? live::ArrivalMode::DpdkSoftware
                                     : live::ArrivalMode::None),
            have_hw_ts || have_sw_ts);
        const std::uint64_t decode_start = cfg.stage_timing ? mono_now_ns() : 0;
        const auto ds = decoder.decode(*udp);
        if (ds.last_status != md::moldudp::MoldudpStatus::Ok) ++win.decode_errors;
        if (cfg.stage_timing) {
          win.decode_ns.push_back(static_cast<std::int64_t>(mono_now_ns() - decode_start));
          const auto& timing = decoder.last_timing();
          win.moldudp_ns.push_back(static_cast<std::int64_t>(timing.moldudp_ns));
          // feed_ns now covers ITCH parsing plus the project/push done inside
          // the callback; subtract those to keep an "itch parse" figure.
          const std::int64_t parse_ns = static_cast<std::int64_t>(timing.feed_ns) -
                                        sink.packet_project_ns - sink.packet_push_ns;
          win.feed_ns.push_back(parse_ns > 0 ? parse_ns : 0);
        }
      }
      rte_pktmbuf_free(m);
    }

    const auto now = std::chrono::steady_clock::now();
    if (cfg.recalibrate_sec > 0 &&
        std::chrono::duration_cast<std::chrono::seconds>(now - last_calib).count() >=
            cfg.recalibrate_sec) {
      clock_offset = calibrate_clock_offset(cfg.port_id, 15);
      last_calib = now;
    }
    if (cfg.stats_interval_sec > 0 &&
        std::chrono::duration_cast<std::chrono::seconds>(now - last_stats).count() >=
            cfg.stats_interval_sec) {
      struct rte_eth_stats port_stats {};
      if (rte_eth_stats_get(cfg.port_id, &port_stats) == 0) {
        win.hw_missed = port_stats.imissed;
        win.hw_errors = port_stats.ierrors;
      }
      const auto& seq = decoder.seq_stats();
      win.seq_gaps = seq.gaps - last_seq.gaps;
      win.seq_missing = seq.missing - last_seq.missing;
      win.seq_restarts = seq.restarts - last_seq.restarts;
      last_seq = seq;
      win.report("dpdk_md");
      win = LatencyWindow{};
      last_stats = now;
    }
  }

  struct rte_eth_stats final_stats {};
  if (rte_eth_stats_get(cfg.port_id, &final_stats) == 0) {
    win.hw_missed = final_stats.imissed;
    win.hw_errors = final_stats.ierrors;
  }
  const auto& final_seq = decoder.seq_stats();
  win.seq_gaps = final_seq.gaps - last_seq.gaps;
  win.seq_missing = final_seq.missing - last_seq.missing;
  win.seq_restarts = final_seq.restarts - last_seq.restarts;
  win.report("dpdk_md_final");
  rte_eth_dev_stop(cfg.port_id);
  rte_eal_cleanup();
  if (::shm_unlink(cfg.queue_name.c_str()) != 0 && errno != ENOENT) {
    std::fprintf(stderr, "[dpdk_md] shm_unlink failed: %s\n", std::strerror(errno));
  }
  return 0;
}
