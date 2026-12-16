#!/usr/bin/env bash
# Verify that tcpreplay reproduces a recording faithfully: replay the pcap into
# one end of a veth pair and capture it on the other end, then compare the
# packet count and the L4-payload SHA-256 of source vs replayed capture.
#
# This is the tooling-correctness check for the SDK path: if replay is lossless
# and byte-identical, the recorded market data can be trusted as the sender-side
# stimulus on the physical benchmark host.
#
# Requires root (veth + tcpreplay + tcpdump). With passwordless sudo for
# tcpdump/tcpreplay/ip, run as a normal user; otherwise run with sudo.
#
# Usage:
#   ./scripts/verify_tcpreplay.sh --pcap recordings/session1/openctp_md.pcap \
#       [--iface-a mdbench0] [--iface-b mdbench1] [--mbps 100] [--keep-out DIR]

set -euo pipefail

PCAP=""
IFACE_A="mdbench0"
IFACE_B="mdbench1"
MBPS="100"
OUT_DIR=""
KEEP=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pcap)     PCAP="$2"; shift 2 ;;
    --iface-a)  IFACE_A="$2"; shift 2 ;;
    --iface-b)  IFACE_B="$2"; shift 2 ;;
    --mbps)     MBPS="$2"; shift 2 ;;
    --out)      OUT_DIR="$2"; shift 2 ;;
    --keep)     KEEP=1; shift ;;
    -h|--help)  sed -n '2,18p' "$0"; exit 0 ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done

[[ -n "$PCAP" ]] || { echo "--pcap is required" >&2; exit 2; }
[[ -f "$PCAP" ]] || { echo "pcap not found: $PCAP" >&2; exit 1; }
command -v tcpreplay >/dev/null || { echo "tcpreplay not installed (apt-get install tcpreplay)" >&2; exit 1; }
command -v tcpdump   >/dev/null || { echo "tcpdump not installed" >&2; exit 1; }
command -v python3   >/dev/null || { echo "python3 not installed" >&2; exit 1; }

if [[ "$(id -u)" -eq 0 ]]; then
  SUDO=""
else
  SUDO="sudo -n"
  $SUDO tcpdump --version >/dev/null 2>&1 || { echo "needs root: run with sudo or grant NOPASSWD (BENCHMARK.md §8.3)" >&2; exit 1; }
fi

HERE="$(cd "$(dirname "$0")" && pwd)"
STAMP="$(date +%Y%m%d_%H%M%S)"
[[ -n "$OUT_DIR" ]] || OUT_DIR="$HERE/../recordings/verify_$STAMP"
mkdir -p "$OUT_DIR"
REPLAYED="$OUT_DIR/replayed.pcap"

cleanup() {
  echo "[verify] cleaning up veth $IFACE_A/$IFACE_B" >&2
  $SUDO ip link del "$IFACE_A" 2>/dev/null || true
}
trap cleanup EXIT

# Fresh veth pair: frames written into A appear on B as real received frames.
$SUDO ip link del "$IFACE_A" 2>/dev/null || true
$SUDO ip link add "$IFACE_A" type veth peer name "$IFACE_B"
# Silence IPv6 on both ends before they come up: otherwise the kernel emits
# neighbour solicitation / MLD frames that inflate the captured packet count.
$SUDO sysctl -qw "net.ipv6.conf.$IFACE_A.disable_ipv6=1" || true
$SUDO sysctl -qw "net.ipv6.conf.$IFACE_B.disable_ipv6=1" || true
$SUDO ip link set "$IFACE_A" up
$SUDO ip link set "$IFACE_B" up
echo "[verify] veth pair ready: $IFACE_A <-> $IFACE_B" >&2

# Stop the capture after exactly the number of packets tcpreplay will send.
# `-c N` makes tcpdump exit by itself, so no root signal is required (a normal
# user cannot signal a root tcpdump in a locked-down shell).
EXPECT_PKTS="$(python3 "$HERE/pcap_digest.py" "$PCAP" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["packets"])')"
echo "[verify] expecting $EXPECT_PKTS packets" >&2

$SUDO tcpdump -i "$IFACE_B" -c "$EXPECT_PKTS" -w "$REPLAYED" -U -s 0 \
  >"$OUT_DIR/tcpdump.log" 2>&1 &
TCPDUMP_PID=$!
sleep 1

echo "[verify] replaying $PCAP at ${MBPS}Mbps ..." >&2
set +e
$SUDO tcpreplay --intf1 "$IFACE_A" --mbps "$MBPS" --loop 1 --stats 1 "$PCAP" \
  >"$OUT_DIR/tcpreplay.log" 2>&1
TC_RC=$?
set -e
wait "$TCPDUMP_PID" 2>/dev/null || true

sed -n '/Actual:.*packets/p;/Successful packets/p' "$OUT_DIR/tcpreplay.log" | head -4 || true

SRC_DIGEST="$(python3 "$HERE/pcap_digest.py" "$PCAP")"
DST_DIGEST="$(python3 "$HERE/pcap_digest.py" "$REPLAYED")"
echo "{\"source\":$SRC_DIGEST,\"replayed\":$DST_DIGEST}" | tee "$OUT_DIR/digest.json"

python3 - "$SRC_DIGEST" "$DST_DIGEST" <<'PY'
import json, sys
src = json.loads(sys.argv[1]); dst = json.loads(sys.argv[2])
ok = (src.get("payload_sha256") == dst.get("payload_sha256")
      and src.get("l4_payload_bytes") == dst.get("l4_payload_bytes")
      and src.get("packets") == dst.get("packets"))
print(json.dumps({
    "verify": ok,
    "packets": f'{src.get("packets")} -> {dst.get("packets")}',
    "l4_payload_bytes": f'{src.get("l4_payload_bytes")} -> {dst.get("l4_payload_bytes")}',
}))
sys.exit(0 if ok else 1)
PY
RC=$?
if [[ "$RC" -eq 0 && "$TC_RC" -eq 0 ]]; then
  echo "[verify] PASS: tcpreplay reproduced the capture byte-for-byte at L4" >&2
else
  echo "[verify] FAIL (tcpreplay rc=$TC_RC, digest rc=$RC)" >&2
fi
[[ "$KEEP" -eq 1 ]] || true
exit "$RC"
