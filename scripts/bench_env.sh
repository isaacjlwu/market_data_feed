#!/usr/bin/env bash
# bench_env.sh —— 低延迟测量环境统一开关（调频 / 睿频 / SMT / C-state）
#
# 用法:
#   sudo ./scripts/bench_env.sh turbo-on    # performance + 睿频开：绝对性能最好，验收用
#   sudo ./scripts/bench_env.sh turbo-off   # performance + 睿频关：固定基频，绑核 A/B 用
#   sudo ./scripts/bench_env.sh restore     # 恢复系统默认
#   ./scripts/bench_env.sh status           # 只读，打印当前环境快照
#
# 说明:
#   1) turbo-on / turbo-off 都会关闭 SMT 与深 C-state，两者只差睿频开关。
#   2) 关闭 SMT 后在线核从 16 减到 8，消费者数量上限随之下降。
#   3) isolcpus 属于内核参数，需要修改 GRUB 并重启，本脚本不处理，status 会检查。
#   4) sysfs 写入重启后丢失，可配合 md-bench-env.service 在开机时自动应用。

set -euo pipefail

SYS=/sys/devices/system
ACTION=${1:-}

usage() {
  cat <<'EOF'
bench_env.sh —— 低延迟测量环境统一开关（调频 / 睿频 / SMT / C-state）

用法:
  sudo ./scripts/bench_env.sh turbo-on    # performance + 睿频开：绝对性能最好，验收用
  sudo ./scripts/bench_env.sh turbo-off   # performance + 睿频关：固定基频，绑核 A/B 用
  sudo ./scripts/bench_env.sh restore     # 恢复系统默认
  ./scripts/bench_env.sh status           # 只读，打印当前环境快照

说明:
  1) turbo-on / turbo-off 都会关闭 SMT 与深 C-state、把 EPP 设为 performance，
     两者只差睿频开关。
  2) 关闭 SMT 后在线核从 16 减到 8，消费者数量上限随之下降。
  3) isolcpus 属于内核参数，需要修改 GRUB 并重启，本脚本不处理，status 会检查。
  4) sysfs 写入重启后丢失，可配合 md-bench-env.service 在开机时自动应用。
EOF
}

require_root() {
  if [ "$(id -u)" -ne 0 ]; then
    echo "错误：$ACTION 需要 root，请用 sudo 运行" >&2
    exit 1
  fi
}

# 把 "0-7,10" 展开成逐行 CPU 编号
online_cpus() {
  local part
  local -a parts
  IFS=',' read -r -a parts <<< "$(cat "$SYS/cpu/online")"
  for part in "${parts[@]}"; do
    if [[ "$part" == *-* ]]; then
      seq "${part%-*}" "${part#*-}"
    else
      printf '%s\n' "$part"
    fi
  done
}

set_governor() {
  local governor=$1 policy found=0
  for policy in "$SYS/cpu/cpufreq"/policy*; do
    [ -d "$policy" ] || continue
    if echo "$governor" > "$policy/scaling_governor" 2>/dev/null; then
      found=1
    else
      echo "warning: 无法把 $(basename "$policy") 设为 $governor" >&2
    fi
  done
  [ "$found" -eq 1 ] || echo "warning: 未找到 cpufreq policy，调频不可用" >&2
}

# HWP 能效偏好；performance 表示优先拉高频率而不是省电
set_epp() {
  local preference=$1 policy found=0
  for policy in "$SYS/cpu/cpufreq"/policy*; do
    [ -e "$policy/energy_performance_preference" ] || continue
    found=1
    if ! echo "$preference" > "$policy/energy_performance_preference" 2>/dev/null; then
      echo "warning: 无法把 $(basename "$policy") 的 EPP 设为 $preference" >&2
    fi
  done
  [ "$found" -eq 1 ] || echo "warning: 未找到 energy_performance_preference，EPP 不可用" >&2
}

# 0 = 开启睿频，1 = 关闭睿频（锁基频）
set_turbo() {
  local value=$1 path="$SYS/cpu/intel_pstate/no_turbo"
  if [ -w "$path" ]; then
    echo "$value" > "$path"
  else
    echo "warning: $path 不可写（非 intel_pstate 驱动？）" >&2
  fi
}

# on | off
set_smt() {
  local mode=$1 path="$SYS/cpu/smt/control"
  if [ ! -w "$path" ]; then
    echo "warning: $path 不可写，SMT 保持不变" >&2
    return
  fi
  echo "$mode" > "$path" 2>/dev/null \
    || echo "warning: 无法设置 SMT=$mode（可能被 BIOS 锁定）" >&2
}

# disable | enable；只操作在线核，避免 cpupower 对离线核报提示
set_cstates() {
  local mode=$1 cpu state latency
  for cpu in $(online_cpus); do
    for state in "$SYS/cpu/cpu$cpu/cpuidle"/state*; do
      [ -d "$state" ] || continue
      latency=$(cat "$state/latency" 2>/dev/null || echo 0)
      if [ "$mode" = disable ]; then
        if [ "$latency" -gt 0 ]; then
          echo 1 > "$state/disable" 2>/dev/null || true
        else
          # POLL 保持启用：忙轮询线程的唤醒路径最短
          echo 0 > "$state/disable" 2>/dev/null || true
        fi
      else
        echo 0 > "$state/disable" 2>/dev/null || true
      fi
    done
  done
}

status() {
  local cpu state latency disabled=0 total=0
  echo "== 环境快照 =="
  printf '在线核    : %s (nproc=%s)\n' "$(cat "$SYS/cpu/online")" "$(nproc)"
  printf 'SMT       : %s\n' "$(cat "$SYS/cpu/smt/control" 2>/dev/null || echo n/a)"
  printf 'governor  : %s\n' \
    "$(cat "$SYS/cpu/cpufreq/policy0/scaling_governor" 2>/dev/null || echo n/a)"
  printf 'no_turbo  : %s  (0=睿频开 1=睿频关)\n' \
    "$(cat "$SYS/cpu/intel_pstate/no_turbo" 2>/dev/null || echo n/a)"
  printf 'EPP       : %s\n' \
    "$(cat "$SYS/cpu/cpufreq/policy0/energy_performance_preference" 2>/dev/null || echo n/a)"
  printf '频率范围  : %s - %s kHz\n' \
    "$(cat "$SYS/cpu/cpufreq/policy0/scaling_min_freq" 2>/dev/null || echo 0)" \
    "$(cat "$SYS/cpu/cpufreq/policy0/scaling_max_freq" 2>/dev/null || echo 0)"
  printf '当前频率  : %s MHz\n' \
    "$(awk -F: '/cpu MHz/{gsub(/ /,"",$2); print $2; exit}' /proc/cpuinfo)"

  for cpu in $(online_cpus); do
    for state in "$SYS/cpu/cpu$cpu/cpuidle"/state*; do
      [ -d "$state" ] || continue
      latency=$(cat "$state/latency" 2>/dev/null || echo 0)
      [ "$latency" -gt 0 ] || continue
      total=$((total + 1))
      if [ "$(cat "$state/disable" 2>/dev/null || echo 0)" = "1" ]; then
        disabled=$((disabled + 1))
      fi
    done
  done
  local poll="n/a" poll_path="$SYS/cpu/cpu0/cpuidle/state0/disable"
  if [ -r "$poll_path" ]; then
    if [ "$(cat "$poll_path")" = "1" ]; then poll="已禁用"; else poll="启用"; fi
  fi
  printf 'C-state   : 已禁用 %s / %s 个 C-state，POLL %s\n' "$disabled" "$total" "$poll"

  if grep -q 'isolcpus=' /proc/cmdline; then
    printf 'isolcpus  : %s\n' \
      "$(tr ' ' '\n' < /proc/cmdline | grep '^isolcpus=' | head -n1)"
  else
    printf 'isolcpus  : 未启用（需改 GRUB 后重启）\n'
  fi
  printf 'cmdline   : %s\n' "$(cat /proc/cmdline)"
}

case "$ACTION" in
  turbo-on)
    require_root
    set_cstates disable
    set_governor performance
    set_epp performance
    set_turbo 0
    set_smt off
    status
    ;;
  turbo-off)
    require_root
    set_cstates disable
    set_governor performance
    set_epp performance
    set_turbo 1
    set_smt off
    status
    ;;
  restore)
    require_root
    set_smt on
    set_cstates enable
    set_governor powersave
    set_epp balance_performance
    set_turbo 0
    status
    ;;
  status)
    status
    ;;
  -h|--help|help|"")
    usage
    ;;
  *)
    echo "未知命令: $ACTION" >&2
    usage
    exit 1
    ;;
esac
