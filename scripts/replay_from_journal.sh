#!/bin/bash
# replay_from_journal.sh <WORK> <JOURNAL_DIR> <COUNT> <INSTRUMENT>
set -E
WORK="${1:-/tmp/quant-ctl/REPLAYJ}"
JDIR="${2:-/dev/shm/quant_ctl_MULTI_PROBE_raw}"
COUNT="${3:-200}"
INSTR="${4:-rb2705}"
OMS_ROOT="/media/isaac/DATA/quant/git/quant-resume-prep/consume_project/oms/build/live"
MD_REPLAY="/tmp/quant-ctl/md_replay"

rm -rf "$WORK" && mkdir -p "$WORK/flow" && rm -f /dev/shm/quant_live_*

cat > "$WORK/live.ini" <<EOF
[md]
front_address=tcp://trading.openctp.cn:30011
broker_id=9999
user_id=${OPENCTP_USER_ID:-}
password=${OPENCTP_PASSWORD:-}
flow_path=$WORK/flow/md
raw_journal_dir=$WORK/raw
exchange_id=SHFE
instruments=$INSTR
queue_capacity=4096
[trader]
front_address=tcp://trading.openctp.cn:30001
broker_id=9999
user_id=${OPENCTP_USER_ID:-}
password=${OPENCTP_PASSWORD:-}
flow_path=$WORK/flow/td
exchange_id=SHFE
instrument_id=$INSTR
price_tick=1
timeout_ms=20000
[strategy]
mode=aggressive
direction=alternate
order_quantity=1
max_orders=$COUNT
price_offset_ticks=0
grid_step_ticks=10
grid_anchor_price=0
target_position=0
[risk]
max_order_quantity=1
max_order_notional=1000000
max_market_age_ns=5000000000
EOF

echo "[replayj] WORK=$WORK journal=$JDIR count=$COUNT instr=$INSTR"
OMS_SEND_TIMING=1 LIVE_APP_CPU=7 LIVE_SDK_CPU=13 \
  "$OMS_ROOT/live_order_manager" "$WORK/live.ini" > "$WORK/oms.log" 2>&1 &
OMS=$!
LIVE_APP_CPU=6 "$OMS_ROOT/live_risk" "$WORK/live.ini" > "$WORK/risk.log" 2>&1 &
RISK=$!
LIVE_APP_CPU=4 LIVE_STRATEGY_REPLAY=1 \
  "$OMS_ROOT/live_strategy" "$WORK/live.ini" > "$WORK/strategy.log" 2>&1 &
STRAT=$!
echo "[replayj] OMS=$OMS RISK=$RISK STRAT=$STRAT"

for i in $(seq 1 40); do
  grep -q "OpenCTP session connected" "$WORK/oms.log" 2>/dev/null && break
  sleep 1
done
echo "[replayj] OMS connected after ${i}s"
sleep 2

echo "[replayj] replaying $COUNT ticks from journal @1000Hz, filter=$INSTR"
"$MD_REPLAY" "$JDIR" --rate 1000 --count "$COUNT" --cpu 2 \
  --instrument "$INSTR" --exchange SHFE 2>&1 | sed 's/^/  /'

for i in $(seq 1 30); do
  SUBMIT=$(grep "submitted=" "$WORK/oms.log" 2>/dev/null | tail -1 | grep -oP 'submitted=\K\d+' || echo 0)
  echo "  +${i}s submit=$SUBMIT"
  [ "$SUBMIT" -gt 0 ] && [ "$i" -ge 3 ] && break
  sleep 1
done
sleep 2

echo
echo "[replayj] === strategy ==="; cat "$WORK/strategy.log"
echo "[replayj] === OMS status ==="; grep "status" "$WORK/oms.log" | tail -1
echo "[replayj] === errors ==="; grep -c "conversion failed" "$WORK/oms.log" 2>/dev/null || echo 0
echo "[replayj] === send_new sample ==="; grep "send_new" "$WORK/oms.log" | head -3

kill -TERM $OMS $RISK $STRAT 2>/dev/null; sleep 1; kill -KILL $OMS $RISK $STRAT 2>/dev/null
echo "[replayj] done"
