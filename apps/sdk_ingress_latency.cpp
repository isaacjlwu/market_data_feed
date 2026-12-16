// SDK-path ingress-latency tool: load ebpf/md_ingress.bpf.o (TC ingress), read
// the per-packet bpf_ktime_get_ns timestamps from the ring buffer, read the
// NormalizedTick stream from the shared-memory queue, match each tick to its
// ingress packet, and report `published_mono_ns - ingress` percentiles.
//
// Requires libbpf + clang (build with -DMD_BUILD_SDK_INGRESS_BPF=ON). Must run
// as root (cap_bpf + cap_net_admin) to load/attach the TC program.
//
// Usage:
//   sudo ./sdk_ingress_latency --iface eth0 --dst-port 7171 \
//       [--match-mode ordinal] [--stats-interval-sec 5] [--queue /quant_live_ticks_v1]

#include "md_ingress.skel.h"

#include <market/bench/ingress_latency.h>
#include <market/live/protocol.h>
#include <market/live/shm_spsc.h>

#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <linux/if_link.h>
#include <net/if.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <thread>

namespace {

struct md_ingress_event {
  std::uint64_t rx_ktime_ns;
  std::uint32_t len;
  std::uint32_t payload_hash;
};

std::atomic<int> g_stop{0};
void handle_stop(int) { g_stop.store(1); }

std::string_view flag_value(int argc, char** argv, std::string_view key,
                            std::string_view def = {}) {
  const std::string eq = std::string("--") + std::string(key) + "=";
  const std::string bare = std::string("--") + std::string(key);
  for (int i = 1; i < argc; ++i) {
    std::string_view a = argv[i];
    if (a.rfind(eq, 0) == 0) return a.substr(eq.size());
    if (a == bare && i + 1 < argc) return argv[i + 1];
  }
  return def;
}

md::bench::IngressLatencyMatcher* g_matcher = nullptr;

int handle_ingress_event(void*, void* data, std::size_t) {
  auto* e = static_cast<md_ingress_event*>(data);
  g_matcher->on_ingress(static_cast<std::int64_t>(e->rx_ktime_ns), e->len,
                        e->payload_hash);
  return 0;
}

void report(const std::string& tag) {
  const auto s = g_matcher->snapshot();
  if (s.samples.empty()) {
    std::printf("[%s] ingress=%llu ticks=%llu matched=%llu unmatched=%llu samples=0\n",
                tag.c_str(), static_cast<unsigned long long>(s.ingress_events),
                static_cast<unsigned long long>(s.ticks_seen),
                static_cast<unsigned long long>(s.matched),
                static_cast<unsigned long long>(s.unmatched));
    return;
  }
  std::printf(
      "[%s] ingress=%llu ticks=%llu matched=%llu unmatched=%llu "
      "latency_ns count=%llu min=%lld p50=%lld p99=%lld p999=%lld max=%lld\n",
      tag.c_str(), static_cast<unsigned long long>(s.ingress_events),
      static_cast<unsigned long long>(s.ticks_seen),
      static_cast<unsigned long long>(s.matched),
      static_cast<unsigned long long>(s.unmatched),
      static_cast<unsigned long long>(s.samples.size()),
      static_cast<long long>(s.min()), static_cast<long long>(s.percentile(0.50)),
      static_cast<long long>(s.percentile(0.99)),
      static_cast<long long>(s.percentile(0.999)), static_cast<long long>(s.max()));
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, handle_stop);
  std::signal(SIGTERM, handle_stop);
  libbpf_set_strict_mode(LIBBPF_STRICT_ALL);

  const std::string iface(flag_value(argc, argv, "iface"));
  if (iface.empty()) {
    std::cerr << "usage: sdk_ingress_latency --iface <dev> [--dst-port N] [--src-port N] "
                 "[--match-mode ordinal|time] [--queue NAME] [--stats-interval-sec N]\n";
    return 2;
  }
  const auto dst_port = static_cast<std::uint32_t>(std::stoul(std::string(flag_value(argc, argv, "dst-port", "0"))));
  const auto src_port = static_cast<std::uint32_t>(std::stoul(std::string(flag_value(argc, argv, "src-port", "0"))));
  const std::string queue_name(flag_value(argc, argv, "queue", live::kTickQueue));
  const std::string mode_s(flag_value(argc, argv, "match-mode", "ordinal"));
  const int stats_sec = std::stoi(std::string(flag_value(argc, argv, "stats-interval-sec", "5")));
  const auto lookback_us = std::stoll(std::string(flag_value(argc, argv, "max-lookback-us", "10000")));

  md::bench::IngressLatencyMatcher matcher(
      mode_s == "time" ? md::bench::IngressMatchMode::TimeProximity
                       : md::bench::IngressMatchMode::Ordinal,
      lookback_us * 1000);
  g_matcher = &matcher;

  const unsigned ifindex = if_nametoindex(iface.c_str());
  if (ifindex == 0) {
    std::cerr << "unknown interface: " << iface << '\n';
    return 1;
  }

  struct md_ingress_bpf* skel = md_ingress_bpf__open();
  if (skel == nullptr) {
    std::cerr << "failed to open md_ingress BPF skeleton\n";
    return 1;
  }
  skel->rodata->target_dst_port = dst_port;
  skel->rodata->target_src_port = src_port;
  if (md_ingress_bpf__load(skel) != 0) {
    std::cerr << "failed to load BPF program\n";
    md_ingress_bpf__destroy(skel);
    return 1;
  }

  struct bpf_tc_hook hook = {};
  hook.sz = sizeof(hook);
  hook.ifindex = ifindex;
  hook.attach_point = BPF_TC_INGRESS;
  if (bpf_tc_hook_create(&hook) != 0) {
    std::cerr << "warning: bpf_tc_hook_create failed (may already exist)\n";
  }
  struct bpf_tc_opts opts = {};
  opts.sz = sizeof(opts);
  opts.prog_fd = bpf_program__fd(skel->progs.md_ingress);
  if (bpf_tc_attach(&hook, &opts) != 0) {
    std::cerr << "failed to attach TC ingress program to " << iface << '\n';
    bpf_tc_hook_destroy(&hook);
    md_ingress_bpf__destroy(skel);
    return 1;
  }
  std::cerr << "[sdk_ingress] attached TC ingress on " << iface
            << " (dst_port=" << dst_port << " src_port=" << src_port << " mode=" << mode_s << ")\n";

  struct ring_buffer* rb = ring_buffer__new(bpf_map__fd(skel->maps.events),
                                            handle_ingress_event, nullptr, nullptr);
  if (rb == nullptr) {
    std::cerr << "ring_buffer__new failed\n";
    bpf_tc_detach(&hook, &opts);
    bpf_tc_hook_destroy(&hook);
    md_ingress_bpf__destroy(skel);
    return 1;
  }

  live::ShmReader<live::NormalizedTick> reader(queue_name);
  auto last_stats = std::chrono::steady_clock::now();
  std::uint64_t last_tick_id = 0;
  bool have_last = false;
  std::cerr << "[sdk_ingress] reading ticks from " << queue_name << "\n";

  while (g_stop.load() == 0) {
    // Drain BPF ring buffer events.
    int drained = ring_buffer__poll(rb, 0);
    if (drained < 0 && drained != -EINTR) std::this_thread::sleep_for(std::chrono::milliseconds(1));

    live::NormalizedTick tick;
    while (reader.try_pop(tick)) {
      if (have_last && tick.tick_id == last_tick_id) continue;
      last_tick_id = tick.tick_id;
      have_last = true;
      matcher.on_tick(static_cast<std::int64_t>(tick.published_mono_ns));
    }

    const auto now = std::chrono::steady_clock::now();
    if (stats_sec > 0 &&
        std::chrono::duration_cast<std::chrono::seconds>(now - last_stats).count() >= stats_sec) {
      report("sdk_ingress");
      last_stats = now;
    }
    std::this_thread::sleep_for(std::chrono::microseconds(50));
  }

  report("sdk_ingress_final");
  ring_buffer__free(rb);
  bpf_tc_detach(&hook, &opts);
  bpf_tc_hook_destroy(&hook);
  md_ingress_bpf__destroy(skel);
  return 0;
}
