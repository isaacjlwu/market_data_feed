#!/usr/bin/env bash
# Run the CTP-SDK vs DPDK latency benchmark pieces on the provisioned host.
#
# Subcommands:
#   env                        print DPDK/hugepage/NIC/timestamp readiness
#   sdk-live   --config F      live SDK path: openctp_md + TC-ingress eBPF
#   sdk-replay --pcap F        replay path: extract -> bridge -> openctp_md (+ eBPF)
#   dpdk       -- PORT ARGS    DPDK receiver (args after `--` go to rte_eal)
#   itch2pcap  --in F --out F  ITCH -> MoldUDP64 -> pcap (MoonGen input)
#
# All binaries default to build/bench-host; override with BIN_DIR=...
# This script never reads OpenCTP credentials: configs are passed through to
# openctp_md untouched.

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BIN_DIR="${BIN_DIR:-$PROJECT_DIR/build/bench-host}"
CMD="${1:-}"; shift || true

die() { echo "error: $*" >&2; exit 2; }
need() { command -v "$1" >/dev/null || die "missing tool: $1"; }
bin() { [[ -x "$BIN_DIR/$1" ]] || die "missing binary $BIN_DIR/$1 (run scripts/bench_host_deploy.sh)"; echo "$BIN_DIR/$1"; }

arg() { printf '%s' "${2:-}"; }

# --- tiny flag parser -------------------------------------------------------
declare -A OPT
parse_flags() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --)    shift; while [[ $# -gt 0 ]]; do OPT[extra]+="$1 "; shift; done ;;
      --*=*) OPT["${1%%=*}"]="${1#*=}"; shift ;;
      --*)   OPT["$1"]="${2:-}"; shift 2 ;;
      *)     OPT[extra]+="$1 "; shift ;;
    esac
  done
}
get() { printf '%s' "${OPT[$1]:-${2:-}}"; }

case "$CMD" in
  # ------------------------------------------------------------------ env ---
  env)
    echo "== hugepages =="; grep -E 'HugePages_(Total|Free)' /proc/meminfo || true
    echo "== dpdk ports =="
    if command -v dpdk-devbind.py >/dev/null; then
      sudo -n python3 "$(command -v dpdk-devbind.py)" --status || true
    else
      echo "dpdk-devbind.py not found"
    fi
    echo "== NICs =="
    for n in /sys/class/net/*; do
      dev="$(basename "$n")"; [[ "$dev" == lo ]] && continue
      drv="$(basename "$(readlink -f "$n/device/driver" 2>/dev/null)" 2>/dev/null || echo -)"
      echo "  $dev driver=$drv"
      command -v ethtool >/dev/null && ethtool -T "$dev" 2>/dev/null | grep -E 'Hardware Transmit|Hardware Receive|PTP Hardware Clock' | sed 's/^/    /' || true
    done
    echo "== cpu =="; nproc; lscpu | grep -E 'Model name|CPU MHz' | head -2
    ;;

  # ------------------------------------------------------------- sdk-live ---
  sdk-live)
    parse_flags "$@"
    CONFIG="$(get --config)"; [[ -n "$CONFIG" ]] || die "--config is required"
    IFACE="$(get --iface)";   [[ -n "$IFACE" ]] || die "--iface is required (NIC receiving the feed)"
    DST_PORT="$(get --dst-port 0)"
    DUR="$(get --duration 60)"
    OUT="$(get --out "$PROJECT_DIR/recordings/sdk_live_$(date +%Y%m%d_%H%M%S)")"
    mkdir -p "$OUT"
    OPENCTP="$(bin openctp_md)"; EB="$(bin sdk_ingress_latency)"
    echo "[sdk-live] out=$OUT iface=$IFACE dst_port=$DST_PORT"
    # eBPF collector as root, business process as the invoking user.
    sudo -n "$EB" --iface "$IFACE" --dst-port "$DST_PORT" --match-mode ordinal \
      --stats-interval-sec 5 >"$OUT/ingress.log" 2>&1 &
    EB_PID=$!
    "$OPENCTP" "$CONFIG" >"$OUT/openctp_md.log" 2>&1 &
    MD_PID=$!
    trap 'kill $MD_PID 2>/dev/null; sudo -n kill $EB_PID 2>/dev/null; wait 2>/dev/null; exit 0' INT TERM
    sleep "$DUR" || true
    kill "$MD_PID" 2>/dev/null || true
    sudo -n kill "$EB_PID" 2>/dev/null || true
    wait 2>/dev/null || true
    echo "[sdk-live] results:"; tail -3 "$OUT/ingress.log"
    ;;

  # ----------------------------------------------------------- sdk-replay ---
  sdk-replay)
    parse_flags "$@"
    PCAP="$(get --pcap)";       [[ -n "$PCAP" ]] || die "--pcap is required"
    FRONT_IP="$(get --front-ip)"; [[ -n "$FRONT_IP" ]] || die "--front-ip is required"
    FRONT_PORT="$(get --front-port)"; [[ -n "$FRONT_PORT" ]] || die "--front-port is required"
    CONFIG="$(get --config)";   [[ -n "$CONFIG" ]] || die "--config is required (a local copy with front_address=127.0.0.1:<port>)"
    PORT="$(get --port 17171)"; RATE="$(get --rate-mbps 100)"
    IFACE="$(get --iface lo)";  DUR="$(get --duration 60)"
    OUT="$(get --out "$PROJECT_DIR/recordings/sdk_replay_$(date +%Y%m%d_%H%M%S)")"
    mkdir -p "$OUT"
    EXTRACT="$(bin extract_ctp_frames)"
    BRIDGE="$(bin ctp_replay_bridge)"
    OPENCTP="$(bin openctp_md)"

    echo "[sdk-replay] step 1/4 extract front->client stream from $PCAP"
    "$EXTRACT" --in "$PCAP" --out "$OUT/ctp_stream.bin" \
      --front-ip "$FRONT_IP" --front-port "$FRONT_PORT" | tee "$OUT/extract.json"

    echo "[sdk-replay] step 2/4 serve the stream on 127.0.0.1:$PORT (${RATE}Mbps)"
    "$BRIDGE" --in "$OUT/ctp_stream.bin" --bind 127.0.0.1 --port "$PORT" \
      --rate-mbps "$RATE" >"$OUT/bridge.log" 2>&1 &
    BR_PID=$!
    sleep 1

    echo "[sdk-replay] step 3/4 collect wire-arrival on $IFACE (optional eBPF)"
    if [[ -x "${BIN_DIR}/sdk_ingress_latency" ]] && sudo -n true 2>/dev/null; then
      sudo -n "${BIN_DIR}/sdk_ingress_latency" --iface "$IFACE" --dst-port 0 \
        --match-mode ordinal >"$OUT/ingress.log" 2>&1 &
      EB_PID=$!
    else
      echo "  (skipped: sdk_ingress_latency or passwordless sudo unavailable)"
      EB_PID=""
    fi

    echo "[sdk-replay] step 4/4 run SDK receiver against the bridge"
    timeout "$DUR" "$OPENCTP" "$CONFIG" >"$OUT/openctp_md.log" 2>&1 || true
    kill "$BR_PID" 2>/dev/null || true
    [[ -n "$EB_PID" ]] && sudo -n kill "$EB_PID" 2>/dev/null || true
    wait 2>/dev/null || true
    echo "[sdk-replay] tick queue written; inspect $OUT/openctp_md.log"
    ;;

  # ---------------------------------------------------------------- dpdk ---
  dpdk)
    parse_flags "$@"
    DPDK="$(bin dpdk_md_feed)"
    EAL=""
    [[ -n "${OPT[extra]:-}" ]] && EAL="${OPT[extra]}"
    UDP_PORT="$(get --udp-port 6000)"
    PORT_ID="$(get --port-id 0)"
    STATS="$(get --stats-interval-sec 5)"
    echo "[dpdk] rte_eal args: $EAL"
    # EAL options must precede the app's own `--` separator.
    # shellcheck disable=SC2086
    sudo -n "$DPDK" $EAL -- --port-id "$PORT_ID" --udp-port "$UDP_PORT" \
      --stats-interval-sec "$STATS"
    ;;

  # ------------------------------------------------------------ itch2pcap ---
  itch2pcap)
    parse_flags "$@"
    IN="$(get --in)"; OUT="$(get --out)"
    [[ -n "$IN" && -n "$OUT" ]] || die "--in <ITCH.bin> --out <pcap> required"
    LIMIT="${OPT[--limit]:-0}"
    "$(bin itch_to_moldudp_pcap)" --in "$IN" --out "$OUT" --limit "$LIMIT"
    ;;

  *)
    sed -n '2,16p' "$0"
    exit 2
    ;;
esac
