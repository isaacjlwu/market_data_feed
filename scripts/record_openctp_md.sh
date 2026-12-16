#!/usr/bin/env bash
# Record an OpenCTP market-data session for offline replay + latency benchmarking.
#
# Produces:
#   <out>/openctp_md.pcap   - tcpdump capture of the CTP front TCP stream
#   <out>/openctp_md.raw/   - raw mmap journal written by openctp_md
#   <out>/meta.json         - credential-free capture metadata (front IP/port,
#                             interface, start/end time, command lines)
#
# Security: this script only ever reads the `front_address` line from your
# config file. Broker id, user id, password and any other secrets are never
# read, printed, or written anywhere.
#
# Usage:
#   sudo -E ./scripts/record_openctp_md.sh \
#       --config path/to/openctp.ini \
#       --out ./recordings/session1 \
#       --binary ./build/bench/openctp_md \
#       [--iface eth0] [--duration 60] [--dry-run]
#
# Without --duration, record until SIGINT (Ctrl-C).

set -euo pipefail

CONFIG=""
OUT=""
BINARY=""
IFACE=""
DURATION=0
DRY_RUN=0

usage() {
  sed -n '2,18p' "$0"
  exit 2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config)   CONFIG="$2"; shift 2 ;;
    --out)      OUT="$2"; shift 2 ;;
    --binary)   BINARY="$2"; shift 2 ;;
    --iface)    IFACE="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --dry-run)  DRY_RUN=1; shift ;;
    -h|--help)  usage ;;
    *) echo "unknown arg: $1" >&2; usage ;;
  esac
done

[[ -n "$CONFIG" ]] || { echo "--config is required" >&2; exit 2; }
[[ -n "$OUT" ]]    || { echo "--out is required" >&2; exit 2; }
[[ -f "$CONFIG" ]] || { echo "config not found: $CONFIG" >&2; exit 1; }

if [[ -z "$BINARY" ]]; then
  BINARY="$(dirname "$0")/../build/bench/openctp_md"
fi

# --- Extract ONLY the front_address line; never echo the whole config. -------
front_line="$(grep -iE '^[[:space:]]*(md\.)?front_address[[:space:]]*=' "$CONFIG" | head -n1 || true)"
front_raw="$(printf '%s' "$front_line" | sed -E 's/^[^=]*=[[:space:]]*//' | tr -d '\r' | xargs)"
[[ -n "$front_raw" ]] || { echo "no front_address found in $CONFIG" >&2; exit 1; }
# Strip any scheme prefix (tcp://, ssl://, etc.) and take host:port.
host_port="$(printf '%s' "$front_raw" | sed -E 's|^[a-zA-Z]+://||')"
front_host="${host_port%:*}"
front_port="${host_port##*:}"

# Resolve host -> first IPv4 (use it as-is if already numeric).
if [[ "$front_host" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  front_ip="$front_host"
else
  front_ip="$(getent ahostsv4 "$front_host" | awk '{print $1; exit}' || true)"
  if [[ -z "$front_ip" ]]; then
    front_ip="$(dig +short "$front_host" A 2>/dev/null | grep -E '^[0-9]' | head -n1 || true)"
  fi
fi
[[ -n "$front_ip" ]] || { echo "could not resolve front host: $front_host" >&2; exit 1; }

# Pick capture interface from the route to the front IP unless overridden.
if [[ -z "$IFACE" ]]; then
  IFACE="$(ip route get "$front_ip" 2>/dev/null | grep -oE 'dev [^ ]+' | awk '{print $2; exit}' || true)"
fi
[[ -n "$IFACE" ]] || { echo "could not determine capture interface; pass --iface" >&2; exit 1; }

mkdir -p "$OUT"
pcap="$OUT/openctp_md.pcap"
journal_dir="$OUT/openctp_md.raw"
meta="$OUT/meta.json"

start_iso="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
start_epoch="$(date +%s)"

if [[ "$DRY_RUN" -eq 1 ]]; then
  cat <<EOF
[dry-run] would record:
  config:      $CONFIG
  binary:      $BINARY
  front:       $front_raw  (host=$front_host port=$front_port ip=$front_ip)
  interface:   $IFACE
  tcpdump:     host $front_ip and tcp port $front_port
  pcap:        $pcap
  journal:     $journal_dir
  duration:    ${DURATION}s (0 = until SIGINT)
No credentials are read or printed.
EOF
  exit 0
fi

[[ -x "$BINARY" ]] || { echo "binary not executable: $BINARY" >&2; exit 1; }
command -v tcpdump >/dev/null || { echo "tcpdump not found" >&2; exit 1; }

# tcpdump needs CAP_NET_RAW. Run the business process as the normal user and
# only elevate the capture, so openctp_md never runs as root. If sudo requires a
# password this fails fast instead of hanging the runbook.
if [[ "$(id -u)" -eq 0 ]]; then
  SUDO=""
else
  SUDO="sudo -n"
  # Probe an allowlisted command (plain `true` is not in the sudoers list).
  $SUDO tcpdump --version >/dev/null 2>&1 || {
    echo "tcpdump needs root: grant passwordless sudo for tcpdump (see BENCHMARK.md §8.3)" >&2
    exit 1
  }
fi

md_pid=""
tcpdump_pid=""
cleanup() {
  echo "[record] stopping..." >&2
  # tcpdump runs as root (it drops to the `tcpdump` user after opening the
  # file), so a normal user cannot signal it. It is therefore started with a
  # self-terminating rotation (-G <seconds> -W 1) and we only wait for it.
  [[ -n "$tcpdump_pid" ]] && kill -0 "$tcpdump_pid" 2>/dev/null && \
    echo "[record] note: capture still running; stop it with: sudo pkill tcpdump" >&2
  [[ -n "$md_pid" ]] && kill "$md_pid" 2>/dev/null || true
  wait 2>/dev/null || true
  end_iso="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  end_epoch="$(date +%s)"
  cat > "$meta" <<EOF
{
  "start_utc": "$start_iso",
  "end_utc": "$end_iso",
  "duration_sec": $((end_epoch - start_epoch)),
  "front_address": "$front_raw",
  "front_host": "$front_host",
  "front_port": $front_port,
  "front_ip": "$front_ip",
  "interface": "$IFACE",
  "pcap": "$pcap",
  "raw_journal_dir": "$journal_dir",
  "tcpdump_filter": "host $front_ip and tcp port $front_port",
  "note": "no credentials recorded"
}
EOF
  echo "[record] wrote $meta" >&2
}
trap cleanup EXIT INT TERM

mkdir -p "$journal_dir"

# -G/-W makes tcpdump exit by itself (status 0) after CAPTURE_SECS, so no root
# signal is needed to stop it.
CAPTURE_SECS="$DURATION"
[[ "$CAPTURE_SECS" -gt 0 ]] || CAPTURE_SECS=86400

# Capture FIRST so the TCP handshake, login and subscribe responses are all in
# the pcap. A replay that starts mid-session cannot drive a fresh SDK login.
$SUDO tcpdump -i "$IFACE" "host $front_ip and tcp port $front_port" \
  -w "$pcap" -U -s 0 -G "$CAPTURE_SECS" -W 1 >"$OUT/tcpdump.log" 2>&1 &
tcpdump_pid=$!
echo "[record] capturing on $IFACE (front $front_ip:$front_port) -> $pcap for ${CAPTURE_SECS}s" >&2
# Let the capture settle before the client connects.
sleep 1

"$BINARY" "$CONFIG" >"$OUT/openctp_md.log" 2>&1 &
md_pid=$!

if [[ "$DURATION" -gt 0 ]]; then
  wait "$tcpdump_pid" 2>/dev/null || true
  echo "[record] duration reached, capture stopped" >&2
fi

wait "$tcpdump_pid" 2>/dev/null || true
