#!/usr/bin/env bash
# Provision a rented bare-metal host for the CTP-SDK vs DPDK latency benchmark.
#
# Does, idempotently and with `--dry-run` support:
#   1. install build/runtime dependencies (compiler, cmake, ninja, libdpdk,
#      clang+libbpf for the TC-ingress eBPF tool, tcpdump, tcpreplay)
#   2. reserve hugepages for DPDK
#   3. build market_data_feed with the DPDK receiver + SDK ingress eBPF tool
#   4. optionally clone+build MoonGen (deprecated, usually fails with libdpdk >= 20)
#   5. apply latency tuning (THP/C-state/governor/IRQ) unless --no-tune
#   6. print the DPDK NIC binding status (binding itself is left explicit)
#
# Usage:
#   sudo ./scripts/bench_host_deploy.sh [--hugepages 2048] [--bench-cores 2-3]
#        [--iface eth1] [--no-tune] [--moongen] [--skip-build] [--dry-run]
#
# Everything this script echoes is credential-free; it never reads OpenCTP
# configs.

set -euo pipefail

HUGEPAGES=2048          # 2 MiB pages => 4 GiB
WITH_MOONGEN=0
SKIP_BUILD=0
DRY_RUN=0
WITH_TUNE=1
BENCH_CORES="2-3"
TUNE_IFACE=""
MOONGEN_DIR="${MOONGEN_DIR:-$HOME/MoonGen}"
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --hugepages)   HUGEPAGES="$2"; shift 2 ;;
    --bench-cores) BENCH_CORES="$2"; shift 2 ;;
    --iface)       TUNE_IFACE="$2"; shift 2 ;;
    --no-tune)     WITH_TUNE=0; shift ;;
    --moongen)     WITH_MOONGEN=1; shift ;;
    --moongen-dir) MOONGEN_DIR="$2"; shift 2 ;;
    --skip-build)  SKIP_BUILD=1; shift ;;
    --dry-run)     DRY_RUN=1; shift ;;
    -h|--help)     sed -n '2,24p' "$0"; exit 0 ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done

run() {
  echo "+ $*"
  [[ "$DRY_RUN" -eq 1 ]] || "$@"
}

SUDO=""
if [[ "$(id -u)" -ne 0 ]]; then
  if [[ "$DRY_RUN" -eq 0 ]]; then
    SUDO="sudo"
    sudo -n true 2>/dev/null || { echo "this script needs root (or run with sudo)" >&2; exit 1; }
  else
    SUDO="sudo"
  fi
fi

# ---- 1. dependencies -------------------------------------------------------
if command -v apt-get >/dev/null; then
  PKGS=(build-essential cmake ninja-build pkg-config git python3 ethtool \
        tcpdump tcpreplay clang llvm libbpf-dev bpftool libelf-dev libpcap-dev \
        libnuma-dev zlib1g-dev meson linux-tools-common linux-tools-generic)
  run $SUDO apt-get update -qq
  # libdpdk / dpdk may live under different names per distro release.
  run $SUDO apt-get install -y "${PKGS[@]}" || true
  run $SUDO apt-get install -y libdpdk-dev dpdk-dev dpdk || true
elif command -v dnf >/dev/null; then
  run $SUDO dnf install -y gcc gcc-c++ cmake ninja-build pkgconf-pkg-config git \
    python3 tcpdump tcpreplay clang llvm libbpf-devel bpftool elfutils-libelf-devel \
    libpcap-devel numactl-devel dpdk dpdk-devel kernel-tools meson
elif command -v yum >/dev/null; then
  run $SUDO yum install -y gcc gcc-c++ cmake ninja-build pkgconfig git python3 \
    tcpdump tcpreplay clang llvm libbpf-devel bpftool elfutils-libelf-devel \
    libpcap-devel numactl-devel dpdk dpdk-devel
else
  echo "unsupported package manager; install deps manually" >&2
fi

if [[ "$DRY_RUN" -eq 0 ]]; then
  pkg-config --exists libdpdk && echo "[deploy] libdpdk: $(pkg-config --modversion libdpdk)" \
    || echo "[deploy] WARNING: pkg-config cannot find libdpdk; build DPDK from source or install libdpdk-dev"
  command -v clang   >/dev/null && echo "[deploy] clang:   $(clang --version | head -1)"
  command -v bpftool >/dev/null && echo "[deploy] bpftool: $(bpftool version | head -1)"
  command -v tcpreplay >/dev/null && echo "[deploy] tcpreplay: $(tcpreplay --version 2>&1 | head -1)"
fi

# ---- 2. hugepages ---------------------------------------------------------
if [[ "$DRY_RUN" -eq 0 ]]; then
  echo "[deploy] reserving $HUGEPAGES x 2MiB hugepages"
  echo "$HUGEPAGES" > /proc/sys/vm/nr_hugepages 2>/dev/null || run $SUDO sysctl -w vm.nr_hugepages="$HUGEPAGES"
  grep -E 'HugePages_(Total|Free)' /proc/meminfo || true
  # Persist across reboots.
  if [[ -w /etc/sysctl.d ]] || [[ -n "$SUDO" ]]; then
    echo "vm.nr_hugepages = $HUGEPAGES" | $SUDO tee /etc/sysctl.d/99-mdbench-hugepages.conf >/dev/null
  fi
else
  run $SUDO sysctl -w vm.nr_hugepages="$HUGEPAGES"
fi

# ---- 2b. latency tuning ---------------------------------------------------
# THP off, C-states off, performance governor, IRQs off the benchmark cores,
# SMT warning, NIC rings/flow-control. Without this the benchmark measures the
# host's jitter instead of the SDK-vs-DPDK difference.
if [[ "$WITH_TUNE" -eq 1 ]]; then
  echo "[deploy] applying latency tuning (bench cores: $BENCH_CORES${TUNE_IFACE:+, iface: $TUNE_IFACE})"
  tune_args=(--bench-cores "$BENCH_CORES")
  [[ -n "$TUNE_IFACE" ]] && tune_args+=(--iface "$TUNE_IFACE")
  [[ "$DRY_RUN" -eq 1 ]] && tune_args+=(--dry-run)
  bash "$PROJECT_DIR/scripts/bench_host_tune.sh" "${tune_args[@]}" || \
    echo "[deploy] WARNING: tuning script returned non-zero; continuing"
fi

# ---- 3. build market_data_feed -------------------------------------------
if [[ "$SKIP_BUILD" -eq 0 ]]; then
  run cmake -S "$PROJECT_DIR" -B "$PROJECT_DIR/build/bench-host" -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    -DMD_BUILD_QUICKFIX=OFF -DMD_BUILD_WONDERTRADER=OFF \
    -DMD_BUILD_LIVE_OPENCTP=ON \
    -DMD_BUILD_MOLDUDP_TOOLS=ON -DMD_BUILD_CTP_REPLAY=ON \
    -DMD_BUILD_DPDK=ON -DMD_BUILD_SDK_INGRESS_BPF=ON
  run cmake --build "$PROJECT_DIR/build/bench-host" -j"$(nproc)"
else
  echo "[deploy] --skip-build: not building"
fi

# ---- 4. MoonGen（可选，且大概率失败）---------------------------------------
# MoonGen 最后更新于 2019 年，依赖 DPDK 17.11/18.02 的 API 与 LuaJIT 2.0，与
# libdpdk >= 20 不兼容，./build.sh 通常直接失败。发送端建议改用：
#   tcpreplay   —— 免 DPDK，内核 PACKET_MMAP，1-10 Gbps 够用
#   pktgen-dpdk —— 与 DPDK 23.11 兼容，-s 0:<pcap> 直接回放
if [[ "$WITH_MOONGEN" -eq 1 ]]; then
  if [[ -d "$MOONGEN_DIR/.git" ]]; then
    echo "[deploy] MoonGen already present at $MOONGEN_DIR"
  else
    run git clone --recursive https://github.com/emmericp/MoonGen.git "$MOONGEN_DIR"
  fi
  if run bash -c "cd '$MOONGEN_DIR' && ./build.sh"; then
    echo "[deploy] MoonGen built. Replay a pcap with its bundled example:"
    echo "  sudo $MOONGEN_DIR/build/MoonGen $MOONGEN_DIR/examples/replay-pcap.lua <pcap> <dpdk-port>"
    echo "  (run '... replay-pcap.lua --help' for the exact rate/loop options)"
  else
    echo "[deploy] MoonGen build FAILED (expected with modern libdpdk)."
    echo "[deploy] Use tcpreplay (no DPDK) or pktgen-dpdk instead; see BENCHMARK.md 8.8.6."
  fi
fi

# ---- 5. DPDK status -------------------------------------------------------
if [[ "$DRY_RUN" -eq 0 ]]; then
  DEVBIND="$(command -v dpdk-devbind.py || true)"
  [[ -n "$DEVBIND" ]] && $SUDO python3 "$DEVBIND" --status || echo "[deploy] dpdk-devbind.py not found"
  echo
  echo "[deploy] Next: bind the benchmark NIC to a DPDK driver, then run"
  echo "         sudo $PROJECT_DIR/scripts/bench_host_run.sh dpdk ..."
  echo "         (see BENCHMARK.md §8 for the exact commands)"
fi
