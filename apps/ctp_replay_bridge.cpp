// Replay a recorded CTP front->client FTD byte stream (produced by
// extract_ctp_frames) over TCP to a CTP SDK instance. Point openctp_md's
// front_address at tcp://<bind>:<port> and it will connect, receive the
// recorded market data, normalize it, and publish NormalizedTick to SHM —
// exactly as if it were a live feed, but under controlled replay timing.
//
// Usage:
//   ctp_replay_bridge --in ctp_stream.bin --bind 127.0.0.1 --port 17171 \
//       [--rate-mbps 100]      # 0 = line rate (default)

#include <market/ctp_replay/replay_bridge.h>

#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>

namespace {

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

std::atomic<int> g_stop{0};
void handle_stop(int) { g_stop.store(1); }

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, handle_stop);
  std::signal(SIGTERM, handle_stop);
  const std::string in(flag_value(argc, argv, "in"));
  const std::string bind(flag_value(argc, argv, "bind", "127.0.0.1"));
  const auto port = static_cast<std::uint16_t>(std::stoul(std::string(flag_value(argc, argv, "port", "17171"))));
  const auto rate_mbps = std::stoull(std::string(flag_value(argc, argv, "rate-mbps", "0")));
  if (in.empty()) {
    std::cerr << "usage: ctp_replay_bridge --in <bytes> [--bind 127.0.0.1] [--port 17171] "
                 "[--rate-mbps 100]\n";
    return 2;
  }
  const std::uint64_t rate_bps = rate_mbps * 1000000ULL;
  try {
    std::cerr << "[ctp_replay] serving " << in << " on " << bind << ":" << port
              << " at " << (rate_mbps == 0 ? "line-rate" : std::to_string(rate_mbps) + " Mbps")
              << "\n";
    md::ctp_replay::run_replay_server(bind, port, in, rate_bps);
    std::cerr << "[ctp_replay] stream delivered\n";
  } catch (const std::exception& error) {
    std::cerr << "[ctp_replay] failed: " << error.what() << '\n';
    return 1;
  }
  return 0;
}
